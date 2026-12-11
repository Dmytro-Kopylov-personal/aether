# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-12

Initial public open-source release.

### Core Proxy
- **Transparent MQTT 3.1.1 & 5.0 forwarding**: Zero-copy raw byte passthrough (`send_raw()`), no re-encoding, supports arbitrary binary and text payloads.
- **TLS & mTLS**: Pure-Rust `rustls` 0.23 (`aws-lc-rs`) supporting client TLS termination, upstream broker TLS, end-to-end TLS, and client certificate verification.
- **Multi-broker failover & resilience**: Backup broker addresses with exponential backoff, semaphore-bounded connection limits (`--max-connections`), and graceful shutdown draining.

### Capture, Storage & Recording
- **SQLite event store**: WAL-mode batched persistence (100 ms / 100 events), indexed queries, full-text search, and global or per-topic retention rules.
- **WebSocket & JSONL streaming**: Real-time JSON event broadcast (`--events-websocket-enabled`), append-only JSONL archival (`--events-file`), and capture-time MQTT wildcard topic filtering (`--capture-topic-filter`).
- **MQTT 5.0 property capture**: User properties, content type, response topic, correlation data, payload format indicator, and reason codes/strings.
- **Recording sessions**: Create, start, stop, delete, and export named recordings as JSONL, CSV (with formula-injection protection), or PCAP.

### UI, CLI & Integrations
- **HTTP API + embedded waterfall UI**: `axum` server with 14 REST endpoints, constant-time Bearer auth (`--api-key` / `--api-key-file`), and single-file waterfall UI embedded directly in the binary (live heatmap, topic sidebar, JSON & hex dump inspector, search, pause/resume, dark/light themes, keyboard shortcuts; overrideable via `--http-ui-dir`).
- **`aetherctl` CLI**: Status, event queries, search, topic summaries, session lifecycle, session diff, and JSONL traffic replay with timing preservation.
- **Optional JSON Schema validation**: Passive per-topic payload validation (`--schema-dir`) emitting `Validation` events without blocking wire traffic.
- **External command hooks**: Direct process execution on `session_start`, `session_stop`, `alert`, `export`, and `topic_publish` triggers with `AETHER_*` environment context.
- **Cloud export & observability**: Native Rust AWS SigV4 S3/MinIO export uploads (`--s3-auto-export`), Prometheus `/metrics` (`--metrics-port`), webhook alerting (`--alert-webhook-url`), Docker Compose stack, and Helm chart.
