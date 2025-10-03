package main

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestETLD1(t *testing.T) {
	// Test cases for etld1 function
	tests := []struct {
		url      string
		expected string
	}{
		{"http://example.com", "example.com"},
		{"https://sub.example.com", "example.com"},
		{"//example.com", "example.com"},
		{"ftp://example.com", "example.com"},
		{"http://localhost", ""},
		{"http://127.0.0.1", ""},
		{"http://天氣即時影像.com", "xn--o1q27dk9g2phj7i77i.com"}, // Punycode normalized
		{"", ""},
		{"  Http://example.com", "example.com"},
	}

	for i, tt := range tests {
		t.Run(fmt.Sprintf("%d", i), func(t *testing.T) {
			result := etld1(tt.url)
			if result != tt.expected {
				t.Errorf("etld1(%q) = %q; want %q", tt.url, result, tt.expected)
			}
		})
	}
}

func BenchmarkDecompress(b *testing.B) {
	testFile := "testdata/data/CC-MAIN-2025-33-00.warc.wat.gz"
	require.FileExists(b, testFile, "Test file should exist")

	for b.Loop() {
		f, err := os.Open(testFile)
		require.NoError(b, err, "Failed to open test file")
		defer f.Close()

		gzReader, err := gzip.NewReader(f)
		require.NoError(b, err, "Failed to open test file")
		defer gzReader.Close()
		scanner := bufio.NewScanner(gzReader)
		for scanner.Scan() {
			_ = strings.TrimSpace(scanner.Text())
		}
	}
}
