package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var readCounter atomic.Int64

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

// WithStats wraps an io.ReadCloser with statistics tracking.
func WithStats(r io.ReadCloser) io.ReadCloser {
	return &statsReader{ReadCloser: r}
}

// ResetStats resets the read statistics.
func ResetStats() {
	readCounter.Store(0)
}

// ReadBytes returns the total number of bytes read until the last reset.
func ReadBytes() (readBytes int64) {
	return readCounter.Load()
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

type statsReader struct {
	io.ReadCloser
}

func (r *statsReader) Read(p []byte) (n int, err error) {
	n, err = r.ReadCloser.Read(p)
	readCounter.Add(int64(n))
	return
}

func splitURI(uri string) (string, string) {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme == "" {
		return "", uri
	}
	return fmt.Sprintf("%s://%s", u.Scheme, u.Host), strings.TrimPrefix(u.Path, "/")
}
