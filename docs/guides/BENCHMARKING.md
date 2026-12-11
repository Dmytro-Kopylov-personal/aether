# Performance Benchmarking

Aether ships two ignored benchmark test suites for measuring end-to-end throughput, latency, and WebSocket event streaming overhead.

---

## Prerequisites

- Rust release toolchain (`--release` enables LTO, single codegen unit, and `opt-level = 3`)
- `mosquitto` on `PATH` (`brew install mosquitto` on macOS, `sudo apt install mosquitto` on Linux)
- `openssl` on `PATH` (for the TLS benchmark scenario)

---

## Benchmark Suites

### 1. Proxy Throughput & Latency (`proxy_performance`)

File: [tests/benchmark/proxy_performance.rs](../../tests/benchmark/proxy_performance.rs)

Measures 10,000 × 100-byte `PUBLISH` round-trips (publish → broker echo → receive) across three scenarios:
1. Direct broker connection (baseline)
2. Through Aether proxy (plaintext TCP)
3. Through Aether proxy (TLS enabled)

```bash
cargo test --release --test proxy_performance benchmark_all -- --ignored --test-threads=1 --nocapture
```

Or using the helper script:

```bash
./scripts/run_performance_benchmark.sh
```

#### Reference Results

Measured on Apple Silicon (arm64), `--release` with LTO, median of 3 runs:

| Scenario | End-to-end throughput | Avg latency |
|----------|----------------------|-------------|
| Direct broker | ~60k msg/s | 0.4 ms |
| Proxy, no TLS | ~55k msg/s | 1.8 ms |
| Proxy, TLS | ~55k msg/s | 2.3 ms |

Proxy overhead is ~10% vs. direct broker (run-to-run variance ±5%).

### 2. WebSocket Event Streaming Overhead (`websocket_overhead`)

File: [tests/benchmark/websocket_overhead.rs](../../tests/benchmark/websocket_overhead.rs)

Measures the overhead of `--enable-events --events-websocket-enabled` compared to forwarding without event emission.

```bash
cargo test --release --test websocket_overhead -- --ignored --test-threads=1 --nocapture
```

---

## Profiling Builds

[Cargo.toml](../../Cargo.toml) includes a `profiling` profile that inherits full release optimizations (`opt-level = 3`, `lto = "fat"`) while keeping debug symbols (`debug = 1`, `strip = "none"`) for flamegraphs (`cargo flamegraph`, `perf`, or Instruments):

```bash
cargo build --profile profiling
```

---

## Tips for Reproducible Numbers

- Always run with `--release` and `--test-threads=1` to avoid cross-test CPU contention.
- Close background CPU-heavy workloads and run at least 3 iterations, taking the median.
- Use `--disable-stats` if benchmarking pure forwarding throughput without per-connection latency histograms.
