package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"time"

	"github.com/bytedance/sonic"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"golang.org/x/net/publicsuffix"
	"golang.org/x/sync/errgroup"
)

const (
	flushEvery  = 100_000
	maxScanSize = 64 * 1024 * 1024
)

// Flags
var (
	watPaths   = flag.String("wat-paths", "", "WAT paths file (required)")
	out        = flag.String("out", "", "Output directory (required)")
	tmp        = flag.String("tmp", "/tmp/domres/map", "Temporary directory")
	workers    = flag.Int("workers", runtime.NumCPU(), "Number of workers")
	limit      = flag.Int("limit", 0, "Limit number of WAT files (0 = no limit)")
	prefix     = flag.String("prefix", "s3://amazonaws.com/commoncrawl/", "Prefix for WAT files")
	cpuprofile = flag.String("cpuprofile", "", "CPU profile output file")
)

var bufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64*1024)
		return &buf
	},
}

var statsTracker = NewReadStatsTracker()

// Counts tracks processing statistics
type Counts struct {
	Pages   int
	Skipped int
	Emitted int
}

// Add combines two MapCounts
func (m Counts) Add(other Counts) Counts {
	return Counts{
		Pages:   m.Pages + other.Pages,
		Skipped: m.Skipped + other.Skipped,
		Emitted: m.Emitted + other.Emitted,
	}
}

func (m Counts) String() string {
	return fmt.Sprintf("pages=%d skipped=%d emitted=%d", m.Pages, m.Skipped, m.Emitted)
}

// WATRecord represents the structure of a WAT record
type WATRecord struct {
	Envelope struct {
		WARCHeaderMetadata struct {
			WARCTargetURI string `json:"WARC-Target-URI"`
		} `json:"WARC-Header-Metadata"`
		PayloadMetadata struct {
			HTTPResponseMetadata struct {
				HTMLMetadata struct {
					Links []struct {
						URL string `json:"url"`
					} `json:"Links"`
				} `json:"HTML-Metadata"`
			} `json:"HTTP-Response-Metadata"`
		} `json:"Payload-Metadata"`
	} `json:"Envelope"`
}

// effectiveTLDPlusOne returns the effective top-level domain plus one for a given domain.
//
// This is copied and modified to ignore non-public suffixes.
func effectiveTLDPlusOne(domain string) (string, error) {
	if strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") || strings.Contains(domain, "..") {
		return "", fmt.Errorf("publicsuffix: empty label in domain %q", domain)
	}
	suffix, icann := publicsuffix.PublicSuffix(domain)
	if len(domain) <= len(suffix) {
		return "", fmt.Errorf("publicsuffix: cannot derive eTLD+1 for domain %q", domain)
	}
	if !icann {
		return "", fmt.Errorf("publicsuffix: non-ICANN domain %q", domain)
	}
	i := len(domain) - len(suffix) - 1
	if domain[i] != '.' {
		return "", fmt.Errorf("publicsuffix: invalid public suffix %q for domain %q", suffix, domain)
	}
	return domain[1+strings.LastIndexByte(domain[:i], '.'):], nil
}

// etld1 extracts the effective top-level domain plus one from a URL
// Returns an empty string if the URL is invalid or doesn't have a valid eTLD+1
func etld1(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	rawURL = strings.TrimSpace(rawURL)
	// Parse the URL to extract the hostname
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	hostname := parsedURL.Hostname()
	if hostname == "" {
		return ""
	}
	// Get the effective TLD plus one
	etldPlusOne, err := effectiveTLDPlusOne(hostname)
	if err != nil {
		return ""
	}
	return etldPlusOne
}

// readWATpaths reads WAT file paths from a file (possibly compressed)
func readWATpaths(ctx context.Context, pathsURI string) ([]string, error) {
	slog.Info("Reading WAT paths", "file", pathsURI)
	file, err := OpenURI(ctx, pathsURI)
	if err != nil {
		return nil, fmt.Errorf("failed to open paths file: %w", err)
	}
	defer file.Close()

	var reader io.Reader = statsTracker.TrackReader(file)

	// Check if file is gzipped
	if strings.HasSuffix(pathsURI, ".gz") {
		gzReader, err := gzip.NewReader(file)
		if err != nil {
			return nil, fmt.Errorf("failed to create gzip reader: %w", err)
		}
		defer gzReader.Close()
		reader = gzReader
	}

	var paths []string
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			paths = append(paths, line)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading paths file: %w", err)
	}

	slog.Info("Read WAT paths", "count", len(paths), "bytes_read", statsTracker.ReadBytes())
	return paths, nil
}

func processWATRecord(raw []byte) (WATParseResult, error) {
	var record WATRecord
	if err := sonic.Unmarshal(raw, &record); err != nil {
		return WATParseResult{}, fmt.Errorf("failed to unmarshal JSON: %w", err)
	}

	// Get source domain
	srcURL := record.Envelope.WARCHeaderMetadata.WARCTargetURI
	srcDom := etld1(srcURL)
	if srcDom == "" {
		return WATParseResult{}, fmt.Errorf("invalid source URL: %s", srcURL)
	}

	res := WATParseResult{SourceDomain: srcDom, TargetDomains: make(map[string]int)}
	links := record.Envelope.PayloadMetadata.HTTPResponseMetadata.HTMLMetadata.Links

	for _, link := range links {
		tgtDom := etld1(link.URL)
		if tgtDom == "" {
			continue // Skip invalid target domains
		}
		// Skip same-domain links
		if tgtDom == srcDom {
			continue
		}
		res.TargetDomains[tgtDom]++
	}
	return res, nil
}

// WATParseResult holds the result of parsing a WAT file.
type WATParseResult struct {
	// SourceDomain is the source domain extracted from the WAT file.
	SourceDomain string
	// TargetDomains is a map of outgoing links to target domains, along with their count
	TargetDomains map[string]int
}

// DomainPair represents a relationship between two domains.
type DomainPair struct {
	SourceDomain string `parquet:"src_dom"`
	TargetDomain string `parquet:"tgt_dom"`
	Count        int    `parquet:"count"`
}

// MapperWorker processes WAT files and writes results to Parquet
type MapperWorker struct {
	pr         PathReader
	outPath    string
	flushEvery int
	batch      []DomainPair
	counts     Counts
	writer     *parquet.GenericWriter[DomainPair]
}

// NewMapperWorker creates a new worker instance
func NewMapperWorker(pr PathReader, outPath string, flushEvery int) (*MapperWorker, error) {
	w := &MapperWorker{
		pr:         pr,
		outPath:    outPath,
		flushEvery: flushEvery,
		batch:      make([]DomainPair, 0),
		counts:     Counts{},
	}
	// Initialize the writer and close it right away, to truncate the parquet
	// and verify these will both work.
	if err := w.openWriter(true); err != nil {
		return nil, fmt.Errorf("failed to open Parquet writer: %w", err)
	}
	if err := w.flush(true); err != nil {
		return nil, fmt.Errorf("failed to close Parquet writer: %w", err)
	}
	return w, nil
}

// Ingest processes a WAT file and returns processing statistics
func (w *MapperWorker) Ingest(ctx context.Context, watPath string) (Counts, error) {
	reader, err := w.openWAT(ctx, watPath)
	if err != nil {
		return w.counts, fmt.Errorf("failed to open WAT file: %w", err)
	}
	defer reader.Close()

	if err := w.openWriter(false); err != nil {
		return w.counts, fmt.Errorf("failed to open Parquet writer: %w", err)
	}

	scanner := bufio.NewScanner(reader)
	// Make sure the scanner can scan big entries.
	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	scanner.Buffer(*buf, maxScanSize)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return w.counts, ctx.Err()
		}

		line := scanner.Bytes()
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		w.counts.Pages++

		parsed, err := processWATRecord(line)
		if err != nil {
			w.counts.Skipped++
			continue
		}
		for tgtDom, count := range parsed.TargetDomains {
			w.batch = append(w.batch, DomainPair{
				TargetDomain: tgtDom,
				SourceDomain: parsed.SourceDomain,
				Count:        count,
			})
			w.counts.Emitted += count
		}

		if len(w.batch) >= w.flushEvery {
			if err := w.flush(false); err != nil {
				return w.counts, fmt.Errorf("failed to flush batch: %w", err)
			}
		}
	}

	// Flush remaining records
	if err := w.flush(true); err != nil {
		return w.counts, fmt.Errorf("failed to flush final batch: %w", err)
	}

	return w.counts, scanner.Err()
}

func (w *MapperWorker) openWAT(ctx context.Context, watPath string) (io.ReadCloser, error) {
	file, err := w.pr.OpenPath(ctx, watPath)
	if err != nil {
		return file, fmt.Errorf("failed to open WAT file: %w", err)
	}
	file = statsTracker.TrackReader(file)
	// Check if file appears to be gzipped
	if strings.HasSuffix(watPath, ".gz") {
		// Try to create gzip reader, but fall back to plain file if it fails
		return gzip.NewReader(file)
	}
	return file, nil
}

func (w *MapperWorker) openWriter(truncate bool) error {
	var (
		f   *os.File
		err error
	)
	if truncate {
		f, err = os.Create(w.outPath)
	} else {
		f, err = os.OpenFile(w.outPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0644)
	}
	if err != nil {
		return fmt.Errorf("failed to create output file: %w", err)
	}
	schema := parquet.SchemaOf(new(DomainPair))
	w.writer = parquet.NewGenericWriter[DomainPair](f, schema, parquet.Compression(&snappy.Codec{}))
	return nil
}

// flush moves the current batch to allRecords and clears the batch
func (w *MapperWorker) flush(close bool) error {
	if len(w.batch) > 0 {
		_, err := w.writer.Write(w.batch)
		w.batch = w.batch[:0] // Clear batch
		if err != nil {
			return err
		}
	}
	if close {
		return w.writer.Close()
	}
	return nil
}

// Set up worker pool
type mapJob struct {
	path string
}

type mapResult struct {
	counts Counts
	id     int
	err    error
}

// mapPhase processes multiple WAT files in parallel
func mapPhase(watPaths []string, tmpDir string, workers int, prefix string, limit int) error {
	// Apply limit if specified
	if limit > 0 && limit < len(watPaths) {
		watPaths = watPaths[:limit]
	}

	// Adjust workers if we have fewer files
	if len(watPaths) < workers {
		workers = len(watPaths)
	}
	chanSize := workers * 2

	slog.Info("Starting map phase", "files", len(watPaths), "workers", workers)

	// Create tmp directory
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return fmt.Errorf("failed to create tmp directory: %w", err)
	}

	jobs := make(chan mapJob, chanSize)
	results := make(chan mapResult, chanSize)

	// Global context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		// Send the jobs.
		for _, path := range watPaths {
			select {
			case jobs <- mapJob{path: path}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		close(jobs)
		return nil
	})

	// Run the workers in parallel.
	for j := range workers {
		g.Go(func() error {
			pr, err := NewPathReader(ctx, prefix)
			if err != nil {
				return fmt.Errorf("failed to create PathReader: %w", err)
			}
			outPath := filepath.Join(tmpDir, fmt.Sprintf("part_%d.parquet", j))
			mapper, err := NewMapperWorker(pr, outPath, flushEvery)
			if err != nil {
				return err
			}

			for job := range jobs {
				if err := ctx.Err(); err != nil {
					return err // Early exit
				}
				counts, err := mapper.Ingest(ctx, job.path)
				results <- mapResult{counts: counts, id: j, err: err}
			}
			return nil
		})
	}
	g.Go(func() error {
		// Collect results
		allStats := Counts{}
		var lastUpdate time.Time

		for i := 1; i <= len(watPaths); i++ {
			var res mapResult
			select {
			case res = <-results:
			case <-ctx.Done():
				return ctx.Err()
			}
			if res.err != nil {
				slog.Error("Error processing file", "fileNum", res.id, "error", res.err)
				continue
			}
			allStats = allStats.Add(res.counts)

			// Log progress every 10 files or at the end
			if time.Since(lastUpdate) > 30*time.Second || i == len(watPaths) {
				slog.Info("Map progress",
					"completed", i,
					"total", len(watPaths),
					"stats", allStats.String(),
					"bytes_read", statsTracker.ReadBytes(),
					"mbit_per_s", float64(statsTracker.AvgSpeedBytesPS())*8/(1024*1024),
				)
				lastUpdate = time.Now()
			}
		}
		slog.Info("Map phase completed", "stats", allStats.String())
		return nil
	})

	// Wait for all goroutines to finish
	return g.Wait()
}

// run executes the main application logic
func run() error {
	// Validate required flags
	if *watPaths == "" {
		return fmt.Errorf("-wat-paths is required")
	}

	if *out == "" {
		return fmt.Errorf("-out is required")
	}

	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			log.Fatal(err)
		}
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}

	// Ensure prefix ends with /
	prefixStr := strings.TrimSuffix(*prefix, "/") + "/"

	// Read WAT paths
	paths, err := readWATpaths(context.Background(), *watPaths)
	if err != nil {
		return fmt.Errorf("failed to read WAT paths: %w", err)
	}

	// Run map phase
	if err := mapPhase(paths, *tmp, *workers, prefixStr, *limit); err != nil {
		return fmt.Errorf("map phase failed: %w", err)
	}

	return nil
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		slog.Error("Failed", "error", err)
		os.Exit(1)
	}
}
