package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/VividCortex/ewma"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/vbauerster/mpb/v8/decor"
)

// OpenURI opens a URI by using a PathReader.
//
// Supported protocols: s3, http, https, file
func OpenURI(ctx context.Context, uri string) (io.ReadCloser, error) {
	prefix, path := splitURI(uri)
	reader, err := NewPathReader(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return reader.OpenPath(ctx, path)
}

func NewPathReader(ctx context.Context, prefix string) (PathReader, error) {
	if strings.HasPrefix(prefix, "s3://") {
		return newS3PathReader(ctx, prefix)
	}
	if strings.HasPrefix(prefix, "http://") || strings.HasPrefix(prefix, "https://") || strings.HasPrefix(prefix, "//") {
		return httpPathReader{
			client:  http.DefaultClient,
			baseURL: strings.TrimSuffix(prefix, "/") + "/",
		}, nil
	}
	if strings.HasPrefix(prefix, "file://") || !strings.Contains(prefix, "://") {
		return localFSPathReader{
			root: strings.TrimPrefix(prefix, "file://"),
		}, nil
	}
	return nil, fmt.Errorf("unsupported prefix: %q", prefix)
}

// PathReader is an interface for reading files from a path.
type PathReader interface {
	// OpenPath opens a file at the specified path.
	OpenPath(ctx context.Context, path string) (io.ReadCloser, error)
}

// TrackReader wraps an io.ReadCloser with statistics tracking.
func TrackReader(r io.ReadCloser) *ReaderStatsTracker {
	return &ReaderStatsTracker{
		ReadCloser: r,
	}
}

// ReadStatsTracker2 is a simple reader that tracks the number of bytes read.
type ReaderStatsTracker struct {
	io.ReadCloser
	ReadBytes int64
}

func (s *ReaderStatsTracker) Read(p []byte) (n int, err error) {
	n, err = s.ReadCloser.Read(p)
	s.ReadBytes += int64(n)
	return n, err
}

// FmtSpeed formats a speed in a human readable way.
func FmtSpeed(speedBPS int64) string {
	return fmt.Sprintf("% .2f", decor.FmtAsSpeed(decor.SizeB1024(speedBPS)))
}

type localFSPathReader struct {
	root string
}

func (r localFSPathReader) OpenPath(ctx context.Context, path string) (io.ReadCloser, error) {
	fullPath := filepath.Join(r.root, path)
	return os.Open(fullPath)
}

func newS3PathReader(ctx context.Context, prefix string) (PathReader, error) {
	u, err := url.Parse(prefix)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "s3" {
		return nil, fmt.Errorf("invalid scheme %q", u.Scheme)
	}
	bucket := u.Host
	key := strings.TrimPrefix(u.Path, "/")

	// Load AWS config
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
	})
	return s3PathReader{
		client: client,
		bucket: bucket,
		prefix: key,
	}, nil
}

type s3PathReader struct {
	client *s3.Client
	bucket string
	prefix string
}

func (r s3PathReader) OpenPath(ctx context.Context, path string) (io.ReadCloser, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(filepath.Join(r.prefix, path)),
	}
	result, err := r.client.GetObject(ctx, input)
	if err != nil {
		return nil, err
	}
	return result.Body, nil
}

type httpPathReader struct {
	client  *http.Client
	baseURL string
}

func (r httpPathReader) OpenPath(ctx context.Context, path string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to get %q: %v", path, resp.Status)
	}
	return resp.Body, nil
}

func splitURI(uri string) (string, string) {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme == "" {
		return "", uri
	}
	return fmt.Sprintf("%s://%s", u.Scheme, u.Host), strings.TrimPrefix(u.Path, "/")
}

// Inspired by
// https://github.com/vbauerster/mpb/blob/d30b560650ec806c82029422335904404814e220/decor/speed.go#L69
func newMovingAverageSpeed() *movingAverageSpeed {
	return &movingAverageSpeed{
		average: ewma.NewMovingAverage(30),
	}
}

type movingAverageSpeed struct {
	average ewma.MovingAverage
	zDur    time.Duration
}

func (d *movingAverageSpeed) SpeedRaw() float64 {
	// ewma implementation may return 0 before accumulating certain number of samples
	if v := d.average.Value(); v != 0 {
		return 1e9 / v
	}
	return 0
}

func (d *movingAverageSpeed) SpeedBytesPS() int64 {
	return int64(math.Round(d.SpeedRaw()))
}

func (d *movingAverageSpeed) EwmaUpdate(n int64, dur time.Duration) {
	if n <= 0 {
		d.zDur += dur
		return
	}
	durPerByte := float64(d.zDur+dur) / float64(n)
	if math.IsInf(durPerByte, 0) || math.IsNaN(durPerByte) {
		d.zDur += dur
		return
	}
	d.zDur = 0
	d.average.Add(durPerByte)
}

func NewETAEstimator(total int) *ETAEstimator {
	return &ETAEstimator{
		total: total,
		avg:   ewma.NewMovingAverage(),
	}
}

// ETAEstimator estimates the remaining time for a task based on the current
// progress.
type ETAEstimator struct {
	total   int
	current int
	avg     ewma.MovingAverage
}

// Add updates the estimator with the number of items processed and the duration
// taken.
func (e *ETAEstimator) Add(n int, dur time.Duration) {
	e.current += n
	e.avg.Add(float64(n) / dur.Seconds())
}

// ETA returns the estimated time remaining for the task.
func (e *ETAEstimator) ETA() time.Duration {
	if e.current == 0 {
		return 0
	}
	remaining := e.total - e.current
	eta := time.Duration(float64(remaining) / e.avg.Value() * float64(time.Second))
	return eta
}
