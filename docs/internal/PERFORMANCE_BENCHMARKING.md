# Performance Benchmarking Guide

This document describes how to benchmark Aether's performance, particularly focusing on event system overhead.

## Overview

Aether includes comprehensive benchmarks to measure:
- **Throughput**: Messages per second
- **Latency**: P50, P95, P99 percentiles
- **Event System Overhead**: Impact of events and processors on performance

## Benchmark Suites

### 1. Event System Overhead Benchmark

**File**: `tests/benchmark/event_system_overhead.rs`

**Purpose**: Measure the performance impact of the event system by comparing:
1. Direct broker connection (baseline)
2. Proxy with events disabled (fastest proxy path)
3. Proxy with events enabled but no processors (serialization overhead)
4. Proxy with events and processors (full overhead)

**Run**:
```bash
# Run all benchmarks
./scripts/run_event_overhead_benchmark.sh

# Or manually:
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_all_event_overhead

# Run individual benchmarks
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_direct_broker
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_no_events
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_events_no_processors
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_proxy_events_with_processors
```

**Configuration**:
- Messages: 50,000 per test
- Message size: 100 bytes
- Latency samples: 1,000

### 2. General Proxy Performance Benchmark

**File**: `tests/benchmark/proxy_performance.rs`

**Purpose**: Compare proxy performance with/without TLS

**Run**:
```bash
cargo test --test proxy_performance --release -- --ignored --nocapture benchmark_all
```

## Understanding Results

### Throughput Metrics

- **Messages per second (msg/s)**: Higher is better
- **Overhead percentage**: How much slower than baseline

Example output:
```
Throughput (msg/s):
  Baseline:                    50000.00
  Proxy (no events):          48000.00 (-4.00%)
  Proxy (events, no proc):    45000.00 (-10.00%)
  Proxy (events + proc):      40000.00 (-20.00%)
```

### Latency Metrics

- **Average latency**: Mean round-trip time
- **P50 (median)**: 50% of requests faster than this
- **P95**: 95% of requests faster than this
- **P99**: 99% of requests faster than this

Example output:
```
Average Latency (ms):
  Baseline:                    2.50
  Proxy (no events):          2.60 (+4.00%)
  Proxy (events, no proc):    2.80 (+12.00%)
  Proxy (events + proc):      3.20 (+28.00%)
```

## Interpreting Event System Overhead

### Expected Overhead Breakdown

1. **Proxy overhead (no events)**: ~2-5%
   - Packet parsing/forwarding
   - Connection management

2. **Events enabled (no processors)**: ~5-15%
   - Event object creation
   - JSON serialization
   - Queue management
   - File I/O (if file transport enabled)

3. **Events + processors**: ~15-30%
   - All of the above
   - Wasm module instantiation
   - Memory allocation/copying
   - Wasm function calls

### Performance Targets

Based on "as fast as possible" requirement:

- **Baseline throughput**: Should match or exceed broker's native performance
- **Proxy overhead**: < 5% for events disabled
- **Event serialization overhead**: < 10% additional
- **Processor overhead**: < 15% additional per processor

## Optimization Opportunities

After benchmarking, identify bottlenecks:

1. **High serialization overhead**:
   - Consider lazy serialization (only serialize if processors need it)
   - Use binary format instead of JSON
   - Batch serialization

2. **High processor overhead**:
   - Reuse Wasm instances (currently creates new instance per event)
   - Optimize memory copying
   - Consider fast-path bypass when no processors

3. **High file I/O overhead**:
   - Use buffered writes
   - Consider async file I/O
   - Disable file transport if not needed

## Running Benchmarks in CI

For continuous performance monitoring:

```bash
# Run benchmarks and save results
cargo test --test event_system_overhead --release -- --ignored --nocapture benchmark_all_event_overhead > benchmark_results.txt

# Compare against baseline
# (Implement comparison script)
```

## Troubleshooting

### Benchmark fails with timeout

- Increase timeout in benchmark code
- Reduce number of messages
- Check broker/proxy are running correctly

### Inconsistent results

- Run multiple times and average
- Ensure system is idle
- Use release mode (`--release`)
- Disable other applications

### High variance in latency

- Increase number of samples
- Warm up connections before measuring
- Ensure consistent network conditions

## Next Steps After Benchmarking

1. **Identify bottlenecks**: Which component adds most overhead?
2. **Create optimization plan**: Prioritize based on impact
3. **Implement optimizations**: Start with highest impact
4. **Re-benchmark**: Verify improvements
5. **Document**: Update this guide with findings

## Related Documentation

- **[EVENT_PROCESSOR_TEST_COVERAGE.md](EVENT_PROCESSOR_TEST_COVERAGE.md)** - Test coverage for event processors
- **[WASM_EVENT_PROCESSOR_GUIDE.md](WASM_EVENT_PROCESSOR_GUIDE.md)** - Creating event processors
- **[CLI_FLAGS.md](CLI_FLAGS.md)** - Configuration flags
