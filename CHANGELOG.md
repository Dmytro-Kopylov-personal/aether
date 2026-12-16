# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.1] - 2026-12-17

### Security
- **Waterfall UI XSS**: Escaped HTML attributes (`"`, `'`) across topic tree and packet detail views, replaced inline `onclick` copy handlers with `addEventListener` bindings, and added `Content-Security-Policy`, `X-Content-Type-Options`, `X-Frame-Options`, and `Referrer-Policy` headers.
- **Packet OOM amplification DoS**: Switched client and backend MQTT packet readers to incremental 16 KiB chunk reading with 30 s body timeouts, added the 10 MiB packet cap to the backend reader, and shrunk oversized buffers after large packets.
- **TLS / auth fail-closed**: Added a 10 s TLS handshake timeout; startup now fails closed on incomplete `--tls-enabled` / `--tls-client-verification` configuration or unreadable/empty `--api-key-file`.
- **WebSocket hardening**: Spawned handshakes per connection with a 5 s timeout, capped concurrent subscribers at 64, added `Origin` validation (CSWSH protection), and aborted sibling tasks on disconnect.
- **Resource & process bounds**: Capped concurrent external hooks (8) with a 1 s alert cooldown and 4 KiB log truncation; bounded background S3 uploads (4) and session exports (500k rows); added timeouts and bucket validation to S3 storage.
- **Alert webhooks & `aetherctl`**: Replaced raw-socket HTTP alerting with `reqwest` (adds HTTPS support, 5 s timeouts, and rate limiting); added CRLF validation and a 64 MiB response cap in `aetherctl`.
- **Localhost-first defaults & storage**: Defaulted `--http-bind` and `--metrics-bind` to `127.0.0.1` (`0.0.0.0` configured explicitly in Docker Compose and Helm); set `0600` Unix permissions on SQLite databases and escaped `LIKE` wildcards in `/api/search`.
- **Container & Kubernetes hardening**: Switched Docker runtime image to a non-root `aether` user and added Helm pod/container `securityContext`.
- **Dependency security updates**: Updated `rusqlite` to `0.43` (`libsqlite3-sys 0.40.0`), `rustls` to `0.23.49`, `rustls-webpki` to `0.103.17`, `serde_json` to `1.0.157`, `webpki-roots` to `1.0.12`, `url` to `2.5.9`, `tokio` to `1.54.2`, and `quinn-proto` to `0.11.19`.

### Fixed
- Aborted detached Tokio tasks and backend broker sockets cleanly on one-sided client disconnects (`ForwarderTaskGuard`).
- Fragmented large PCAP export payloads at 1460-byte TCP MSS to prevent IPv4 `u16` length truncation/overflow, and fixed case-insensitive direction matching.
- Gated outbound packet parsing behind `--enable-events` to avoid wasted work when capture is disabled.

### Documentation
- Replaced Mermaid diagrams with custom SVG architecture, hot-path, TLS mode, and session lifecycle diagrams, and updated all docs to present-tense current state.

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
