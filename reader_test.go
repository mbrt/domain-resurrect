package main

import (
	"io"
	"net"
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

func TestLocalPathReader(t *testing.T) {
	pr, err := NewPathReader(t.Context(), "testdata")
	require.NoError(t, err)
	f, err := pr.OpenPath(t.Context(), "data/CC-MAIN-2025-33-00.warc.wat.gz")
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	// Read all data
	n, err := io.Copy(io.Discard, f)
	assert.NoError(t, err)
	assert.Equal(t, n, int64(161734))
}

func TestLocalStack(t *testing.T) {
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
		Key:    aws.String("foo.txt"),
		Body:   strings.NewReader("hello world"),
	})
	assert.NoError(t, err)
}

func newTestS3Client(t *testing.T) *s3.Client {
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
