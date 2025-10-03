package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/bytedance/sonic"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"golang.org/x/net/idna"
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
	workers    = flag.Int("workers", runtime.NumCPU(), "Number of workers")
	limit      = flag.Int("limit", 0, "Limit number of WAT files (0 = no limit)")
	prefix     = flag.String("prefix", "s3://amazonaws.com/commoncrawl/", "Prefix for WAT files")
	cpuprofile = flag.String("cpuprofile", "", "CPU profile output file")
	logFile    = flag.String("log-file", "", "Log file path")
)

var bufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64*1024)
		return &buf
	},
}

// Counts tracks processing statistics
type Counts struct {
	Pages        int
	Skipped      int
	Emitted      int
	Downloaded   int64
	Uncompressed int64
	Duration     time.Duration
}

// Add combines two Counts
func (m Counts) Add(other Counts) Counts {
	return Counts{
		Pages:        m.Pages + other.Pages,
		Skipped:      m.Skipped + other.Skipped,
		Emitted:      m.Emitted + other.Emitted,
		Downloaded:   m.Downloaded + other.Downloaded,
		Uncompressed: m.Uncompressed + other.Uncompressed,
		Duration:     m.Duration + other.Duration,
	}
}

// Sub subtracts other from m
func (m Counts) Sub(other Counts) Counts {
	return Counts{
		Pages:        m.Pages - other.Pages,
		Skipped:      m.Skipped - other.Skipped,
		Emitted:      m.Emitted - other.Emitted,
		Downloaded:   m.Downloaded - other.Downloaded,
		Uncompressed: m.Uncompressed - other.Uncompressed,
		Duration:     m.Duration - other.Duration,
	}
}

func (m Counts) String() string {
	return fmt.Sprintf(
		"pages=%d skipped=%d emitted=%d downloaded=%d uncompressed=%d cpu_time=%s",
		m.Pages, m.Skipped, m.Emitted, m.Downloaded, m.Uncompressed,
		FormatDuration(m.Duration))
}

// FormatDuration returns a human-readable string with hours, minutes, seconds,
// or milliseconds.
//
// Examples: "3h 25m", "20m 11s", "20s", "150ms"
func FormatDuration(d time.Duration) string {
	totalSeconds := int64(d.Seconds())
	hours := totalSeconds / 3600
	minutes := (totalSeconds % 3600) / 60
	seconds := totalSeconds % 60
	milliseconds := d.Milliseconds()

	switch {
	case hours > 0:
		if minutes > 0 {
			return fmt.Sprintf("%dh %dm", hours, minutes)
		}
		return fmt.Sprintf("%dh", hours)
	case minutes > 0:
		if seconds > 0 {
			return fmt.Sprintf("%dm %ds", minutes, seconds)
		}
		return fmt.Sprintf("%dm", minutes)
	case seconds > 0:
		return fmt.Sprintf("%ds", seconds)
	default:
		return fmt.Sprintf("%dms", milliseconds)
	}
}

func adjustForParallel(d time.Duration, workers int) time.Duration {
	return d / time.Duration(workers)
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

// etld1 extracts the effective top-level domain plus one from a URL.
//
// Returns an empty string if the URL is invalid or doesn't have a valid eTLD+1.
// The result is normalized to punycode (ASCII-compatible encoding)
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
	// Convert hostname to ASCII (punycode) for normalization
	asciiHostname, err := idna.ToASCII(hostname)
	if err != nil {
		return ""
	}
	// Get the effective TLD plus one
	etldPlusOne, err := effectiveTLDPlusOne(asciiHostname)
	if err != nil || !utf8.ValidString(etldPlusOne) {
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

	tracker := TrackReader(file)
	var reader io.Reader = tracker

	// Check if file is gzipped
	if strings.HasSuffix(pathsURI, ".gz") {
		gzReader, err := gzip.NewReader(tracker)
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

	slog.Info("Read WAT paths", "count", len(paths), "bytes_read", tracker.ReadBytes)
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
	flushEvery int
	batch      []DomainPair
	writer     *parquet.GenericWriter[DomainPair]
}

// NewMapperWorker creates a new worker instance
func NewMapperWorker(pr PathReader, outPath string, flushEvery int) (*MapperWorker, error) {
	w, err := os.Create(outPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create output file: %w", err)
	}
	schema := parquet.SchemaOf(new(DomainPair))
	pw := parquet.NewGenericWriter[DomainPair](w, schema, parquet.Compression(&snappy.Codec{}))
	return &MapperWorker{
		pr:         pr,
		flushEvery: flushEvery,
		batch:      make([]DomainPair, 0),
		writer:     pw,
	}, nil
}

func (w *MapperWorker) Close() error {
	return w.writer.Close()
}

// Ingest processes a WAT file and returns processing statistics
func (w *MapperWorker) Ingest(ctx context.Context, watPath string) (Counts, error) {
	stats := Counts{}
	start := time.Now()

	reader, readStats, err := w.openWAT(ctx, watPath)
	if err != nil {
		return stats, fmt.Errorf("failed to open WAT file: %w", err)
	}
	defer reader.Close()

	scanner := bufio.NewScanner(reader)
	// Make sure the scanner can scan big entries.
	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	scanner.Buffer(*buf, maxScanSize)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return stats, ctx.Err()
		}

		line := scanner.Bytes()
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		stats.Pages++

		parsed, err := processWATRecord(line)
		if err != nil {
			stats.Skipped++
			continue
		}
		for tgtDom, count := range parsed.TargetDomains {
			w.batch = append(w.batch, DomainPair{
				TargetDomain: tgtDom,
				SourceDomain: parsed.SourceDomain,
				Count:        count,
			})
			stats.Emitted += count
		}

		if len(w.batch) >= w.flushEvery {
			if err := w.writeBatch(false); err != nil {
				return stats, fmt.Errorf("failed to flush batch: %w", err)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return stats, fmt.Errorf("error scanning WAT file: %w", err)
	}

	// Flush remaining records
	if err := w.writeBatch(true); err != nil {
		return stats, fmt.Errorf("failed to flush final batch: %w", err)
	}

	// Update processing duration
	stats.Duration = time.Since(start)
	stats.Downloaded = readStats.RawBytes()
	stats.Uncompressed = readStats.UncompressedBytes()

	return stats, nil
}

func (w *MapperWorker) openWAT(ctx context.Context, watPath string) (io.ReadCloser, readStats, error) {
	stats := readStats{}
	file, err := w.pr.OpenPath(ctx, watPath)
	if err != nil {
		return file, stats, fmt.Errorf("failed to open WAT file: %w", err)
	}
	file = TrackReader(file)
	stats.raw = file.(*ReaderStatsTracker)

	// Wrap with gzip reader if needed
	if strings.HasSuffix(watPath, ".gz") {
		gzReader, err := gzip.NewReader(file)
		if err != nil {
			file.Close()
			return nil, stats, fmt.Errorf("failed to create gzip reader: %w", err)
		}
		stats.uncompressed = TrackReader(gzReader)
		return stats.uncompressed, stats, nil
	}
	return file, stats, nil
}

// writeBatch moves the current batch to allRecords and clears the batch
func (w *MapperWorker) writeBatch(flush bool) error {
	if len(w.batch) == 0 {
		return nil
	}
	if _, err := w.writer.Write(w.batch); err != nil {
		return err
	}
	if flush {
		if err := w.writer.Flush(); err != nil {
			return err
		}
	}

	w.batch = w.batch[:0] // Clear batch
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
func mapPhase(
	ctx context.Context,
	watPaths []string,
	outDir string,
	workers int,
	prefix string,
	limit int,
) error {
	// Apply limit if specified
	if limit > 0 && limit < len(watPaths) {
		watPaths = watPaths[:limit]
	}

	// Adjust workers if we have fewer files
	if len(watPaths) < workers {
		workers = len(watPaths)
	}
	chanSize := workers * 2

	// Ensure prefix ends with /
	prefix = strings.TrimSuffix(prefix, "/") + "/"

	slog.Info("Starting map phase", "files", len(watPaths), "workers", workers)

	// Create out directory
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return fmt.Errorf("failed to create out directory: %w", err)
	}

	jobs := make(chan mapJob, chanSize)
	results := make(chan mapResult, chanSize)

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
			outPath := filepath.Join(outDir, fmt.Sprintf("part_%d.parquet", j))
			mapper, err := NewMapperWorker(pr, outPath, flushEvery)
			if err != nil {
				return err
			}
			defer func() {
				if err := mapper.Close(); err != nil {
					slog.Error("Failed to close mapper", "worker", j, "error", err)
				}
			}()

			for job := range jobs {
				if err := ctx.Err(); err != nil {
					slog.Info("Worker shutting down gracefully", "worker", j)
					return err // Early exit
				}
				counts, err := mapper.Ingest(ctx, job.path)
				results <- mapResult{counts: counts, id: j, err: err}
			}
			slog.Info("Worker completed processing", "worker", j)
			return nil
		})
	}
	g.Go(func() error {
		// Collect results
		absStats := Counts{}
		eta := NewETAEstimator(len(watPaths))
		downSpeed := newMovingAverageSpeed()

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

			// Update stats
			counts := res.counts
			absStats = absStats.Add(counts)
			wallDuration := adjustForParallel(counts.Duration, workers)
			eta.Add(1, wallDuration)
			downSpeed.EwmaUpdate(counts.Downloaded, wallDuration)

			// Log progress every 20 seconds, or at the end.
			if time.Since(lastUpdate) > 20*time.Second || i == len(watPaths) {
				compressRatio := 100 * (1 - (float64(absStats.Downloaded) / float64(absStats.Uncompressed)))
				slog.Info("Map progress",
					"completed", i,
					"total", len(watPaths),
					"stats", absStats.String(),
					"down_speed", FmtSpeed(downSpeed.SpeedBytesPS()),
					"compress_ratio", fmt.Sprintf("%.2f%%", compressRatio),
					"wall_time", FormatDuration(adjustForParallel(absStats.Duration, workers)),
					"eta", FormatDuration(eta.ETA()),
				)
				lastUpdate = time.Now()
			}
		}
		slog.Info("Map phase completed",
			"stats", absStats.String(),
			"wall_time", FormatDuration(adjustForParallel(absStats.Duration, workers)),
		)
		return nil
	})

	// Wait for all goroutines to finish
	return g.Wait()
}

type readStats struct {
	raw          *ReaderStatsTracker
	uncompressed *ReaderStatsTracker
}

func (r readStats) RawBytes() int64 {
	if r.raw == nil {
		return 0
	}
	return r.raw.ReadBytes
}

func (r readStats) UncompressedBytes() int64 {
	if r.uncompressed == nil {
		return 0
	}
	return r.uncompressed.ReadBytes
}

// setupLogging configures slog to write to both stderr and the specified log file
func setupLogging(logfilePath string) (*os.File, error) {
	if logfilePath == "" {
		// No log file specified, use default logging
		return nil, nil
	}

	// Create a multi-writer that writes to both stderr and the log file
	logFile, err := os.OpenFile(logfilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file %q: %w", logfilePath, err)
	}
	multiWriter := io.MultiWriter(os.Stderr, logFile)
	handler := slog.NewTextHandler(multiWriter, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	slog.SetDefault(slog.New(handler))
	slog.Info("Logging initialized", "logfile", logfilePath)

	return logFile, nil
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

	// Set up signal handling for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Channel to receive OS signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start signal handler goroutine
	go func() {
		sig := <-sigChan
		slog.Info("Received signal, initiating graceful shutdown", "signal", sig)
		cancel()
	}()

	// Read WAT paths
	paths, err := readWATpaths(ctx, *watPaths)
	if err != nil {
		return fmt.Errorf("failed to read WAT paths: %w", err)
	}

	// Run map phase
	if err := mapPhase(ctx, paths, *out, *workers, *prefix, *limit); err != nil {
		return fmt.Errorf("map phase failed: %w", err)
	}

	return nil
}

func main() {
	flag.Parse()

	// Setup logging (must be done before any slog calls)
	logFile, err := setupLogging(*logFile)
	if err != nil {
		slog.Error("Failed to set up logging", "error", err)
		os.Exit(1)
	}
	if logFile != nil {
		defer func() {
			_ = logFile.Close()
		}()
	}

	if err := run(); err != nil {
		if errors.Is(err, context.Canceled) {
			slog.Info("Application shut down gracefully")
			slog.Error("Interrupted")
		} else {
			slog.Error("Failed", "error", err)
		}
		if logFile != nil {
			_ = logFile.Close()
		}
		os.Exit(1)
	}
}
