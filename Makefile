# Makefile for domain-resurrect Python project

.PHONY: test test-python

test: test-python test-go

# Test targets
test-python:
	uv run pytest test_*.py

test-go:
	go test . -v
