#!/bin/bash
# Run proxy performance benchmarks comparing direct, proxy, and proxy with TLS

set -e

echo "Running proxy performance benchmarks..."
echo "This will measure throughput and latency for:"
echo "  1. Direct connection (baseline)"
echo "  2. Proxy without TLS"
echo "  3. Proxy with TLS termination"
echo ""

# Build in release mode for accurate benchmarks
echo "Building in release mode..."
cargo build --release --test proxy_performance

echo ""
echo "Running benchmarks..."
echo ""

# Run all benchmarks
cargo test --test proxy_performance --release -- --ignored --nocapture benchmark_all

echo ""
echo "Benchmarks complete!"