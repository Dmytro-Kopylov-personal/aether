#!/bin/bash
# Run event system overhead benchmark
# This compares proxy performance with different event configurations

set -e

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║     Event System Overhead Benchmark                         ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""
echo "This benchmark measures:"
echo "  1. Direct broker connection (baseline)"
echo "  2. Proxy with events disabled (stats enabled)"
echo "  3. Proxy with no events, no stats (max throughput)"
echo "  4. Proxy with events enabled but no processors"
echo "  5. Proxy with events and processors"
echo ""
echo "Building in release mode..."
cargo build --release --bin aether

echo ""
echo "Running benchmark (this may take several minutes)..."
echo ""

# Run the comprehensive benchmark
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_all_event_overhead

echo ""
echo "Benchmark complete! Results saved above."
echo ""
echo "To run individual benchmarks:"
echo "  cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_direct_broker"
echo "  cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_no_events"
echo "  cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_events_no_processors"
echo "  cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_events_with_processors"
