#!/bin/bash

set -e

echo "=== Running Benchmarks ==="

# Broker benchmarks
echo "Running broker benchmarks..."
go test ./benchmarks -bench=Broker -benchmem -run=^$ -count=5

# Replay benchmarks
echo "Running replay benchmarks..."
go test ./benchmarks -bench=Replay -benchmem -run=^$ -count=5

echo "=== Benchmarks Complete ==="