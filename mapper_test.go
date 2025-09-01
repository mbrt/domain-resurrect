package main

import (
	"fmt"
	"testing"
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
