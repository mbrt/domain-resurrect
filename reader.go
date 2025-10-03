package main

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func NewPathReader(ctx context.Context, prefix string) (PathReader, error) {
	if strings.HasPrefix(prefix, "s3://") {
		return newS3PathReader(ctx, prefix)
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
	client := s3.NewFromConfig(cfg)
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
