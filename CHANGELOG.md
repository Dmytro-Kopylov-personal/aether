# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-09-25

### Added
- **SQLite capture storage**: Persistent event storage with indexed queries. Batch writer
  flushes every 100ms or 100 events. Configurable retention (default 7 days).
  `--sqlite-enabled`, `--sqlite-path`, `--sqlite-retention-days`.
- **HTTP API + waterfall UI**: axum server serving REST API and embedded waterfall UI
  on a single port (overrideable with `--http-ui-dir`).
  14 endpoints: `/api/health`, `/api/events`, `/api/events/{id}`, `/api/topics`,
  `/api/stats`, `/api/search`, `/api/connections`, `/api/sessions` (GET/POST),
  `/api/sessions/{id}` (GET/DELETE), `/api/sessions/{id}/start` (POST),
  `/api/sessions/stop` (POST), `/api/sessions/{id}/export` (GET).
  `--http-port`, `--http-ui-dir`.
- **aetherctl CLI**: status, event queries, search, topics, session management, and
  traffic replay from JSONL exports (`--timing` preserves inter-message gaps,
  `--topic`/`--limit` filter the replay). Point it at any instance with
  `AETHER_SERVER` / `AETHER_API_KEY`.
- **MQTT 5.0 property capture**: User properties, content type, response topic, correlation
  data, payload format indicator, reason codes and strings extracted from v5 packets and
  included in event output.
- **Hex dump viewer**: Binary payloads displayed as hex dump + ASCII side-by-side in UI.
- **Payload search**: Full-text search across topics and payloads via `/api/search`, with
  debounced live search in the UI.
- **Connection-aware views**: Connection list in sidebar, per-connection waterfall filter,
  connection count in header stats.
- **Pause/resume**: Freeze the waterfall — events buffer and replay on resume.
- **JSONL export**: Download current session data from the UI.
- **Dark/light theme**: Toggle + localStorage persistence.
- **Keyboard shortcuts**: Space=pause, Esc=clear, /=focus search.
- **Docker health check**: HTTP-based health check hitting `/api/health`.
- **Docker Compose**: HTTP port 8080, SQLite volume mount, all new CLI flags.

### Changed
- **Removed** Wasm verification, Merkle sequencing, and proof server. Aether is now a
  focused MQTT capture proxy.
- **Removed** `rmp-serde` dependency. WebSocket events use JSON.
- **Removed** `rustls-pemfile` dependency. PEM parsing migrated to `rustls-pki-types`
  (the `rustls-pemfile` crate is unmaintained).
- **Updated** `rustls` 0.23.40 → 0.23.45 (RUSTSEC-2026-0285: TLS 1.3 handshake messages
  accepted across encryption level boundaries).

### Performance
Measured on Apple Silicon (arm64), release build with LTO, 10,000 × 100-byte
PUBLISH round-trips (publish → broker echo → receive), median of 3 runs:
- Direct broker baseline: **~60k msg/s end-to-end** (avg latency 0.4 ms)
- Proxy no-TLS: **~55k msg/s end-to-end** (avg latency 1.8 ms)
- Proxy TLS: **~55k msg/s end-to-end** (avg latency 2.3 ms)
- Proxy overhead vs direct: **~10%** (run-to-run variance ±5%)

---

## [0.1.0] - 2025-01-15

> **Historical (pre-pivot).** This release shipped the Wasm verification and Merkle
> sequencing stack. That architecture was removed in 0.2.0, which refocused Aether
> on transparent MQTT capture proxying.

### Added
- **MQTT Proxy**: High-performance transparent MQTT proxy with zero-copy parsing
- **TLS Support**: Full TLS support including termination, upstream TLS, and client certificate verification
- **Wasm Verification**: WebAssembly-based message validation with Wasmtime integration
- **Merkle Sequencing**: Batch verified messages into Merkle trees for blockchain anchoring
- **Event System**: Comprehensive event-driven architecture for observability
  - MQTT packet capture (JSONL file output)
  - WebSocket streaming (MessagePack binary format)
  - Event processors (Wasm plugin interface)
- **High Performance**: Channel-based architecture eliminates lock contention
  - Channel-based sequencer (lock-free, +58.5% improvement)
  - Packet batching (reduces syscall overhead)
  - Buffer reuse (minimizes allocations)
  - Current throughput: ~75-80k msg/s (pre-optimisation baseline)

### Performance
- **Channel-based sequencer**: Lock-free design with dedicated task (+58.5% improvement)
- **Packet batching**: Batches up to 10 packets per write (configurable)
- **Buffer reuse**: Reuses buffers across packet reads/writes
- **WebSocket optimization**: Lazy encoding, larger buffer (10k events)
- **Throughput**: ~75-80k msg/s (pre-optimisation baseline, vs ~35-43k original baseline)

### Technical Details
- Zero-copy MQTT parsing using `mqttbytes`
- Async runtime: Tokio (cross-platform support)
- Merkle tree generation using `rs-merkle`
- Wasm execution using `wasmtime`
- Event serialization: JSON (file) and MessagePack (WebSocket)

### Documentation
- Comprehensive user documentation
- Wasm validation guide with examples
- Wasm event processor guide
- CLI flags reference
- Performance benchmarking guide

### Examples
- Wasm validation examples (GPS, length checks, etc.)
- Rust validator examples
- Event processor examples
- WebSocket capture client
