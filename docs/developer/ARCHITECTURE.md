# Architecture

Aether is a transparent, async/Tokio MQTT 3.1.1 and 5.0 capture proxy written in safe Rust. It sits between MQTT clients and any backend broker, forwarding raw binary packets without re-encoding while tapping traffic into SQLite, WebSocket, and JSONL outputs.

![Aether Architecture](../diagrams/architecture.svg)

---

## Core Design Principles

1. **Byte-exact passthrough** — Incoming MQTT frames are forwarded to the broker via `send_raw(&packet_buf)` with zero re-encoding. Arbitrary payloads (binary, Protobuf, CBOR, JSON, plain text) pass through unmodified.
2. **Non-blocking capture** — Event emission, storage, WebSocket streaming, hooks, and optional JSON Schema validation run asynchronously off the wire path and never block or drop MQTT traffic.
3. **Zero mutexes on the hot path** — Per-connection I/O uses bounded `mpsc` channels (`capacity = 256`) and lock-free `ArcSwap` pointers for reconnect sender swaps and active session ID injection.
4. **Broker-agnostic** — Works in front of any standard MQTT broker (Mosquitto, EMQX, HiveMQ, VerneMQ, AWS IoT, etc.) with no broker plugins required.

---

## Per-Connection Concurrency

![Per-Connection Concurrency and Hot Path](../diagrams/packet-pipeline.svg)

Each accepted client connection (`src/proxy/server.rs`, bounded by a `tokio::sync::Semaphore` via `--max-connections`) spawns a dedicated connection handler (`src/proxy/connection.rs`) paired with a `BackendForwarder` (`src/proxy/forwarder.rs`):

- **Client reader task** — Reads framed MQTT packets into a reusable `BytesMut` buffer (`read_packet_into`), detects protocol version (`3.1.1` vs `5.0`) on `CONNECT`, parses metadata without cloning topic/payload bytes (`topic_ref()` / `payload_ref()`), taps the event emitter if `--enable-events` is set, and forwards the original wire buffer to the backend writer channel.
- **Backend writer task** — Drains the bounded `mpsc` channel, batches consecutive packets (`--packet-batch-*`), and flushes raw wire bytes to the broker stream. The channel sender is stored inside `ArcSwap<Option<Arc<mpsc::Sender<BytesMut>>>>` so backend reconnects swap senders atomically without locking.
- **Backend reader task** — Reads broker responses (`CONNACK`, `SUBACK`, outbound `PUBLISH`, etc.) into a reused buffer, taps outbound events, and writes raw bytes directly back to the client stream. On broker disconnect, reconnects with exponential backoff across configured `--backend-addresses`.

---

## Protocol Framing & Parsing

`src/proxy/protocol.rs` provides a unified parser over `mqttbytes` for both MQTT 3.1.1 and MQTT 5.0:

- Auto-detects protocol version from the `CONNECT` packet's protocol level byte (`4` = v3.1.1, `5` = v5.0).
- Extracts packet type, topic, QoS, payload length, and MQTT 5.0 properties (user properties, content type, response topic, correlation data, reason codes/strings) for capture metadata.
- If a packet cannot be parsed as a known structure, Aether still forwards the raw wire bytes so clients and brokers are never broken by vendor extensions.

---

## Capture Pipeline & Storage

When `--enable-events` is enabled, events flow through:

1. **Topic filtering** (`src/events/topic_filter.rs`) — Optional MQTT wildcard filter (`+`, `#`) via `--capture-topic-filter`.
2. **Session tagging** (`src/events/session_aware.rs`) — Decorates every event with the active recording session ID using a single lock-free `ArcSwap::load()` (~1 ns).
3. **Optional schema validation** (`src/validation.rs`) — When `--schema-dir` is set, validates matching topics' JSON payloads passively and emits `Validation` events on mismatch. Non-matching topics and binary traffic are unaffected.
4. **Multi-transport fan-out** (`src/events/multi_transport.rs`) — Bounded channel fans out concurrently to:
   - **SQLite** (`src/storage/sqlite.rs`) — Batched WAL-mode writer (flushes every 100 ms or 100 events), indexed queries, full-text search, per-topic retention cleanup, and session recording.
   - **WebSocket** (`src/events/websocket.rs`) — Real-time JSON event broadcast to connected UIs and capture clients.
   - **JSONL file** (`src/events/transport.rs`) — Append-only line-delimited JSON archive.

---

## HTTP API, Embedded UI & Integrations

- **HTTP server** (`src/http.rs`) — `axum` server exposing REST endpoints for events, search, topics, connections, stats, and session management/export (`JSONL`, `CSV`, `PCAP`), protected by constant-time Bearer token authentication (`--api-key`).
- **Embedded Waterfall UI** (`ui/index.html`) — Compiled directly into the `aether` binary via `include_str!` so single-binary installs work from any directory, with `--http-ui-dir` available to override with custom static files.
- **External hooks** (`src/hooks.rs`) — Direct process spawn (no shell) on `session_start`, `session_stop`, `alert`, `export`, and `topic_publish` triggers, passing context via `AETHER_*` environment variables.
- **Cloud export** (`src/cloud.rs`) — Native Rust AWS SigV4 uploads to S3 / MinIO without an AWS SDK dependency.
- **Observability** (`src/metrics.rs`, `src/alerting.rs`) — Prometheus `/metrics` exporter (`--metrics-port`) and fire-and-forget webhook alerting (`--alert-webhook-url`).

---

## Module Map

```text
src/
  main.rs                 CLI parsing and startup wiring
  config.rs               YAML + CLI configuration
  proxy/
    server.rs             TCP/TLS listener, connection semaphore, graceful shutdown
    connection.rs         Per-client reader/writer tasks and event tapping
    forwarder.rs          Backend connection, batching, multi-broker failover
    protocol.rs           Unified MQTT 3.1.1 / 5.0 framing and metadata extraction
    tls.rs                rustls 0.23 server/client TLS and mTLS configuration
    stats.rs              Lock-free per-connection latency and packet counters
  events/                 Event schema, topic filter, session tagging, transports
  storage/                SQLite batch store + PCAP export writer
  http.rs                 axum REST API + embedded waterfall UI
  session.rs              Recording session lifecycle management
  validation.rs           Optional JSON Schema payload validator
  hooks.rs                External command hook runner
  cloud.rs                Native S3 / MinIO SigV4 uploader
  alerting.rs             Webhook alerts with credential redaction
  metrics.rs              Prometheus metrics exporter
  util.rs                 Constant-time comparison and filename sanitization
aetherctl/                CLI client for sessions, queries, diff, and JSONL replay
ui/index.html             Single-page waterfall UI (embedded into binary)
fuzz/                     cargo-fuzz targets for packet parsing and config handling
```
