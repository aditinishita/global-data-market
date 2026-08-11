#!/bin/bash

set -e

echo "=== Running All Tests ==="

# Unit tests
echo "Running unit tests..."
go test ./... -v -race -count=1

# Integration tests
echo "Running integration tests..."
go test ./tests/... -v -race -count=1 -timeout=5m

# Feed handler tests
echo "Running feed handler tests..."
cd feed-handler && cargo test -- --nocapture

# Property-based tests
echo "Running property-based tests..."
go test ./tests -run TestProperty -v -count=1

# Stress tests
echo "Running stress tests..."
go test ./tests -run TestStress -v -count=1 -timeout=10m

# Failure scenario tests
echo "Running failure scenario tests..."
go test ./tests -run TestFailure -v -count=1

echo "=== All Tests Passed ==="