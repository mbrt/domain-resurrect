package main

import (
	"compress/gzip"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/localstack"
)

const testWAT = "data/CC-MAIN-2025-33-00.warc.wat.gz"

func TestSplitURI(t *testing.T) {
	tests := []struct {
		name           string
		uri            string
		expectedPrefix string
		expectedPath   string
	}{
		{"s3", "s3://my-bucket/dir/foo.txt", "s3://my-bucket", "dir/foo.txt"},
		{"http", "http://localhost:8080/path.wat.gz", "http://localhost:8080", "path.wat.gz"},
		{"file", "file:///testdata/warc.wat.gz", "file://", "testdata/warc.wat.gz"},
		{"implicit file", "testdata/warc.wat.gz", "", "testdata/warc.wat.gz"},
		{"absolute file", "/tmp/warc.wat.gz", "", "/tmp/warc.wat.gz"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix, path := splitURI(tt.uri)
			assert.Equal(t, tt.expectedPrefix, prefix)
			assert.Equal(t, tt.expectedPath, path)
		})
	}
}

func TestLocalPathReader(t *testing.T) {
	pr, err := NewPathReader(t.Context(), "testdata")
	require.NoError(t, err)
	f, err := pr.OpenPath(t.Context(), testWAT)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	// Read all data
	n, err := io.Copy(io.Discard, f)
	assert.NoError(t, err)
	assert.Equal(t, n, int64(161734))
}

func TestHTTPPathReader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/"+testWAT, r.URL.Path)
		http.ServeFile(w, r, "testdata/"+testWAT)
	}))
	t.Cleanup(srv.Close)

	pr, err := NewPathReader(t.Context(), srv.URL)
	require.NoError(t, err)
	f, err := pr.OpenPath(t.Context(), testWAT)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	// Read all data
	n, err := io.Copy(io.Discard, f)
	assert.NoError(t, err)
	assert.Equal(t, n, int64(161734))
}

func TestS3PathReader(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := t.Context()
	client := newTestS3Client(t)
	// create bucket
	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String("my-bucket"),
	})
	require.NoError(t, err)

	// upload
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("my-bucket"),
		Key:    aws.String("dir/foo.txt"),
		Body:   strings.NewReader("hello world"),
	})
	assert.NoError(t, err)

	// test S3PathReader
	pr, err := NewPathReader(t.Context(), "s3://my-bucket/dir")
	require.NoError(t, err)
	f, err := pr.OpenPath(t.Context(), "foo.txt")
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	// Read all data
	b, err := io.ReadAll(f)
	assert.NoError(t, err)
	assert.Equal(t, string(b), "hello world")
}

func TestStatsReader(t *testing.T) {
	r := TrackReader(io.NopCloser(strings.NewReader("hello world")))
	b, _ := io.ReadAll(r)
	assert.Equal(t, len(b), int(r.ReadBytes))
}

func TestInnerStatsReader(t *testing.T) {
	paths, err := filepath.Glob("testdata/data/*.gz")
	require.NoError(t, err)
	require.NotEmpty(t, paths)

	// Find the size of all the files
	var totalSize int64
	for _, path := range paths {
		info, err := os.Stat(path)
		require.NoError(t, err)
		totalSize += info.Size()
	}
	assert.Equal(t, totalSize, int64(459800))

	var trackers []*ReaderStatsTracker

	// Test the inner stats reader
	for _, path := range paths {
		f, err := os.Open(path)
		require.NoError(t, err)
		defer f.Close()
		r := TrackReader(f)
		trackers = append(trackers, r)
		gzr, err := gzip.NewReader(r)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, gzr)
		require.NoError(t, err)
	}

	trackedBytes := int64(0)
	for _, r := range trackers {
		trackedBytes += r.ReadBytes
	}
	assert.Equal(t, totalSize, trackedBytes)
}

func newTestS3Client(t *testing.T) *s3.Client {
	t.Helper()
	// https://docs.localstack.cloud/aws/integrations/testing/testcontainers/
	ctx := t.Context()
	container, err := localstack.Run(ctx,
		"localstack/localstack:4",
		testcontainers.CustomizeRequest(testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Env: map[string]string{"SERVICES": "s3"},
			},
		}),
	)
	require.NoError(t, err)
	testcontainers.CleanupContainer(t, container)

	// AWS SDK v2 config
	require.NoError(t, err)
	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "4566")
	require.NoError(t, err)

	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_ENDPOINT_URL", "http://"+net.JoinHostPort(host, port.Port()))

	// AWS SDK v2 config
	cfg, err := config.LoadDefaultConfig(ctx)
	require.NoError(t, err)

	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
	})
	return client
}
