# Contributing to Aether

## Setup

```bash
git clone https://github.com/Dmytro-Kopylov-personal/aether.git
cd aether
cargo build
```

Prerequisites: Rust stable (1.95+), `mosquitto` on PATH for integration tests (`brew install mosquitto` on macOS, `apt install mosquitto` on Linux).

## Running tests

```bash
cargo test                          # unit + integration (requires mosquitto)
cargo clippy --all-targets -- -D warnings  # lint
cargo fmt --all -- --check          # format check
cargo audit                         # dependency vulnerability scan
```

## Project layout

```
src/
  main.rs          — CLI entry point
  config.rs        — YAML + CLI config
  proxy/           — core proxy (connection handling, forwarding, TLS, stats)
  events/          — event emission, transport (SQLite, WebSocket, JSONL, WebSocket server)
  storage/         — persistence backends (sqlite, pcap)
  http.rs          — HTTP API + waterfall UI serving
  hooks.rs         — external command hooks
  cloud.rs         — S3/MinIO upload
  alerting.rs      — webhook alerting
  validation.rs    — JSON Schema validation
  util.rs          — helpers (constant-time compare, hex dump)
ui/
  index.html       — single-page waterfall UI
tests/
  integration/     — integration tests
  benchmark/       — performance benchmarks
  common/          — test helpers
fuzz/              — cargo-fuzz targets
```

## What to contribute

Bug reports, documentation fixes, and improvements to existing features are welcome. Before starting a large feature, please open an issue to discuss scope.

Aether stays focused: transparent MQTT capture proxy, not a broker, not a general protocol analyzer. Features that fit: better capture formats, UI improvements, protocol-level enhancements (MQTT 5.0 properties, CONNECT packet details). Features that don't: clustering, replication, general-purpose HTTP proxies.

## License

MIT OR Apache-2.0, at your option.
