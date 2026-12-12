# Aether — MQTT Capture Proxy

A transparent, high-performance MQTT proxy that forwards traffic without modification and captures every message for real-time debugging, historical analysis, and session-based recording.

**Supports MQTT 3.1.1 and MQTT 5.0.**

![Aether waterfall UI showing live MQTT traffic](docs/screenshots/waterfall.png)

---

## Why Aether?

You're debugging an MQTT system. You need to see what messages are actually flowing between clients and the broker. The built-in tools fall short:

- **Wireshark** — overkill for application-layer debugging, no MQTT-specific UI, hard to filter by topic
- **MQTT Explorer** — client-side only, can't see traffic between other clients and the broker
- **`mosquitto_sub -v`** — raw text output, no search, no history, no structure

Aether sits between your clients and the broker. It forwards every byte without modification, captures every packet, and gives you a real-time waterfall view, full-text search, and session-based recording — all backed by SQLite. Works with **any** MQTT broker.

---

## Architecture

![Aether MQTT capture proxy architecture](docs/diagrams/architecture.svg)

**Data flow:** Clients connect over TCP or TLS (MQTT 3.1.1 / 5.0) and Aether forwards the **raw binary MQTT bytes** untouched via `send_raw()` (zero re-encode — works with binary, Protobuf, CBOR, JSON, or any payload). When `--enable-events` is enabled, a **non-blocking passive tap** emits events through `SessionAwareEmitter` (a single lock-free `ArcSwap::load()`, ~1 ns) into a bounded `mpsc` channel that fans out to SQLite, WebSocket, and JSONL. Payload JSON Schema validation (`--schema-dir`) is strictly **optional** and passive — it only checks topics with a matching `.json` schema and never blocks or alters wire traffic.

## Quick start

```bash
# install (binary lands in ~/.cargo/bin)
cargo install --path .

# Quick demo: proxy against a public test broker — no config needed
aether \
    --backend-host test.mosquitto.org --backend-port 1883 \
    --enable-events --sqlite-enabled --http-port 8080
# Open http://localhost:8080 — live waterfall, zero setup

# run (proxy on :1883, broker on :1884)
aether

# with SQLite storage + HTTP API + waterfall UI
aether \
    --enable-events \
    --sqlite-enabled \
    --http-port 8080
# Open http://localhost:8080 in a browser

# with WebSocket streaming for live waterfall
aether \
    --enable-events \
    --events-websocket-enabled \
    --sqlite-enabled \
    --http-port 8080

# generate demo traffic — 20 topics, ~20 msg/s (needs mosquitto-clients)
./scripts/demo_publisher.sh   # publishes through the proxy (default :1883)
./scripts/demo_subscriber.sh  # subscribes to # — adds the outbound direction

# point at a remote broker
aether --backend-host mqtt.example.com --backend-port 1883

# secure deployment with API key auth
aether \
    --enable-events --sqlite-enabled --http-port 8080 \
    --api-key "$(openssl rand -hex 32)"
```

---

## Features

### Core proxy
- **Transparent forwarding** — raw byte passthrough, zero re-encode, MQTT 3.1.1 + 5.0
- **TLS** — client → proxy and proxy → broker, with client certificate verification
- **Multi-broker failover** — configure backup broker addresses with exponential backoff
- **Graceful shutdown** — drain active connections, configurable timeout
- **Connection limiting** — semaphore-bounded concurrent connections

### Capture & storage
- **SQLite** — indexed persistence with retention policies and full-text search
- **WebSocket** — real-time JSON event streaming for live UIs
- **JSONL file** — append-only event log for archival

### Recording sessions
- **Named sessions** — group captured events into time-bounded recordings
- **Session lifecycle** — create, start, stop, delete via HTTP API
- **Export** — download sessions as JSONL, CSV, or PCAP
- **Auto-upload** — push exports to cloud storage (S3/MinIO) on export

### Waterfall UI
- **Real-time waterfall** — every PUBLISH packet rendered as a colour heatmap
- **Topic sidebar** — sorted by message rate, filterable
- **Message inspector** — payload viewer with JSON syntax highlighting and hex dump
- **MQTT 5.0 properties** — user properties, content type, correlation data, reason codes
- **Search** — full-text search across topics and payloads
- **Connection list** — per-client filtering, message counts
- **Sessions tab** — create, manage, and export recording sessions
- **Dark/light theme** — persisted in localStorage

### Validation
- **JSON Schema validation** — validate MQTT payloads against JSON schemas
- **Per-topic schemas** — flat JSON Schema files, one per topic pattern (e.g. `sensors_temperature.json` matches `sensors/temperature`)

### Hooks
- **External command hooks** — run user-defined commands on session start/stop, alerts, exports, and topic publishes
- **Environment variable context** — event metadata passed as `AETHER_*` env vars
- **Topic filtering** — MQTT wildcard matching (`+`, `#`) for publish hooks

### Cloud storage
- **S3 / MinIO** — upload session exports to S3-compatible object storage
- **AWS SigV4 signing** — native Rust implementation, no AWS SDK dependency

### Observability
- **Prometheus metrics** — connection counts, event rates, batch stats on a configurable port (`--metrics-port`)
- **Alert webhooks** — fire-and-forget HTTP POST on broker disconnect, reconnect failure, TLS errors
- **Structured logging** — JSON or text format via `tracing-subscriber`

### CLI tool (`aetherctl`)
- **Session management** — `aetherctl sessions list | create | start | stop | delete | export | diff`
- **Export formats** — JSONL, CSV, PCAP

---

## HTTP API

When `--http-port` and `--sqlite-enabled` are set:

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/health` | Health check (no auth) |
| GET | `/api/events` | Query events (topic, kind, time range, direction, session, pagination) |
| GET | `/api/events/{id}` | Single event by database ID |
| GET | `/api/topics` | Topic list with message counts |
| GET | `/api/stats` | Aggregate statistics |
| GET | `/api/search?q=term` | Full-text search across topic + payload |
| GET | `/api/connections` | Connection list |
| GET | `/api/sessions` | List sessions |
| POST | `/api/sessions` | Create session |
| GET | `/api/sessions/{id}` | Get session |
| DELETE | `/api/sessions/{id}` | Delete session |
| POST | `/api/sessions/{id}/start` | Start recording |
| POST | `/api/sessions/stop` | Stop active session |
| GET | `/api/sessions/{id}/export` | Export (jsonl, csv, pcap) |

Authentication: `Authorization: Bearer <api-key>` header (optional, configured via `--api-key`). Constant-time comparison prevents timing side-channel attacks.

---

## Configuration

All options can be set via CLI flags or a YAML config file (`-c config.yaml`).

### Core

| Flag | Default | Description |
|------|---------|-------------|
| `--proxy-port` | 1883 | Port to listen on |
| `--backend-host` | localhost | Broker host |
| `--backend-port` | 1884 | Broker port |
| `--backend-addresses` | — | Additional brokers for failover (comma-separated) |
| `--max-connections` | 10000 | Max simultaneous client connections |
| `--api-key` | — | API key for HTTP and WebSocket auth |

Config-file-only options: `shutdown_timeout_secs` (default 30) — graceful shutdown drain timeout.

### TLS

| Flag | Default | Description |
|------|---------|-------------|
| `--tls-enabled` | off | Accept TLS from clients |
| `--tls-cert` / `--tls-key` | — | Server certificate and key |
| `--tls-ca` | — | CA cert for client verification |
| `--tls-client-verification` | off | Require client certificates |
| `--backend-tls-enabled` | off | Connect to broker with TLS |
| `--backend-tls-ca` | — | CA cert for broker verification |
| `--backend-tls-insecure` | off | Skip broker cert verification (testing only) |

### Event capture

| Flag | Default | Description |
|------|---------|-------------|
| `--enable-events` | off | Enable capture |
| `--events-file <path>` | — | Append events to JSONL file |
| `--events-websocket-enabled` | off | Enable WebSocket streaming |
| `--events-websocket-port` | auto (first available) | WebSocket server port |
| `--capture-topic-filter` | — | Topic filter for event capture (MQTT wildcards) |

### SQLite

| Flag | Default | Description |
|------|---------|-------------|
| `--sqlite-enabled` | off | Persist events to SQLite |
| `--sqlite-path` | aether.db | Database path |
| `--sqlite-retention-days` | 7 | Auto-delete events older than N days (0 = forever) |

### HTTP server

| Flag | Default | Description |
|------|---------|-------------|
| `--http-port <port>` | — | HTTP API + UI server port |
| `--http-bind <addr>` | 127.0.0.1 | HTTP server bind address (use `0.0.0.0` for LAN/Docker) |
| `--http-ui-dir <path>` | embedded | Override embedded UI with static files from a directory |

### Validation

| Flag | Default | Description |
|------|---------|-------------|
| `--schema-dir <path>` | — | JSON Schema directory for payload validation |

### Hooks

| Flag | Default | Description |
|------|---------|-------------|
| `--hooks-file <path>` | — | YAML file with hook definitions |

### Cloud storage (S3/MinIO)

| Flag | Default | Description |
|------|---------|-------------|
| `--s3-endpoint <url>` | — | S3-compatible endpoint |
| `--s3-bucket <name>` | — | Bucket name |
| `--s3-access-key` | — | Access key |
| `--s3-secret-key` | — | Secret key |
| `--s3-region` | — | Region (e.g., us-east-1) |
| `--s3-auto-export` | off | Upload session exports to S3 automatically |

### Alerting

| Flag | Default | Description |
|------|---------|-------------|
| `--alert-webhook-url <url>` | — | HTTP webhook for critical alerts |

### Observability

| Flag | Default | Description |
|------|---------|-------------|
| `--metrics-port <port>` | — | Prometheus `/metrics` endpoint |
| `--metrics-bind <addr>` | 127.0.0.1 | Prometheus server bind address (use `0.0.0.0` for LAN/Docker) |
| `--disable-stats` | off | Disable per-connection stats |
| `--log-format text\|json` | text | Log output format |

---

## Session workflow

![Aether recording session lifecycle](docs/diagrams/session-workflow.svg)

## Hook configuration

Hooks are defined in the config file or a separate YAML file:

```yaml
hooks:
  - name: "notify-slack"
    trigger: "session_start"
    command: "sh"
    args: ["-c", "curl -X POST -d \"Session $AETHER_SESSION_NAME started\" \"$SLACK_WEBHOOK\""]
    timeout_secs: 10

  - name: "log-sensor-publishes"
    trigger: "topic_publish"
    command: "/usr/local/bin/log-event.sh"
    args: []
    topic_filter: "sensors/#"
    timeout_secs: 5

  - name: "on-alert"
    trigger: "alert"
    command: "/usr/local/bin/page-oncall.sh"
    args: []
    timeout_secs: 30
```

Valid triggers: `session_start`, `session_stop`, `alert`, `export`, `topic_publish`.

Hooks are spawned directly (no shell), so `args` are passed to the command
verbatim. To use shell features like `$VAR` expansion, invoke a shell:
`command: "sh"` with `args: ["-c", "..."]` as in the example above.
`$AETHER_*` variables are set by the hook runner; other variables come from
the proxy's own environment.

Context is passed via environment variables:
`AETHER_HOOK_EVENT` always; `AETHER_SESSION_ID`, `AETHER_SESSION_NAME`,
`AETHER_SESSION_DESCRIPTION` for session triggers; `AETHER_ALERT_TYPE`,
`AETHER_ALERT_DETAILS` for `alert`; `AETHER_TOPIC` for `topic_publish`;
`AETHER_FORMAT` for `export`.

---

## Schema validation

Schemas are flat JSON Schema files in the schema directory, one per topic
pattern. `/` in a topic is written as `_` in the file name; `#` is the
multi-level wildcard:

```
schemas/
  sensors_temperature.json   # exact topic sensors/temperature
  sensors_#.json             # any topic under sensors/
```

An exact match takes priority over a `#` wildcard. Validation failures are
logged at warn level and emitted as a `Validation` event kind — traffic is
never blocked.

---

## Cloud storage

Exports can be automatically uploaded to S3-compatible storage:

```bash
aether \
    --enable-events --sqlite-enabled --http-port 8080 \
    --s3-endpoint https://s3.amazonaws.com \
    --s3-bucket aether-sessions \
    --s3-access-key "$AWS_ACCESS_KEY_ID" \
    --s3-secret-key "$AWS_SECRET_ACCESS_KEY" \
    --s3-region us-east-1 \
    --s3-auto-export
```

Supports any S3-compatible API (AWS S3, MinIO, Ceph, DigitalOcean Spaces). Uses AWS SigV4 signing implemented natively — no AWS SDK dependency. A `MockCloudStorage` is available for tests.

---

## aetherctl CLI

```bash
# Install
cargo install --path aetherctl

# List sessions
aetherctl sessions list

# Create and start
aetherctl sessions create --name "debug-prod-001"
aetherctl sessions start 1

# Stop and export
aetherctl sessions stop
aetherctl sessions export 1 --format csv

# Diff two sessions
aetherctl sessions diff 1 2 --topic "sensors/#"

# Delete
aetherctl sessions delete 1
```

Set `AETHER_SERVER` (e.g. `http://localhost:8080`) and `AETHER_API_KEY` environment variables to point at your Aether instance.

---

## TLS

```bash
# clients connect with TLS, proxy connects to broker in plaintext
aether \
    --tls-enabled \
    --tls-cert server.crt \
    --tls-key server.key

# full TLS (client → proxy → broker all encrypted)
aether \
    --tls-enabled --tls-cert server.crt --tls-key server.key \
    --backend-tls-enabled --backend-tls-ca ca.crt
```

---

## Docker

```bash
docker compose -f docker/docker-compose.yml up
```

Exposes:
- MQTT proxy on `:1883`
- HTTP API + UI on `:8080`
- Prometheus metrics on `:9090`
- SQLite persisted via `aether-data` volume

---

## Performance

Measured on Apple Silicon (arm64), `--release` with LTO, 10,000 × 100-byte PUBLISH
round-trips (publish → broker echo → receive), median of 3 runs. Reproduce with
`cargo test --release --test proxy_performance benchmark_all -- --ignored --test-threads=1`.

| Scenario | End-to-end throughput | Avg latency |
|----------|----------------------|-------------|
| Direct broker | ~60k msg/s | 0.4 ms |
| Proxy, no TLS | ~55k msg/s | 1.8 ms |
| Proxy, TLS | ~55k msg/s | 2.3 ms |

Proxy overhead: ~10% (run-to-run variance ±5%). All PUBLISH packets are forwarded as raw bytes (no re-encode). The event hot path adds one `ArcSwap::load()` (~1ns) for session ID injection and a lock-free mpsc send.

---

## How does it compare?

| Tool | Captures server-side traffic | MQTT-specific UI | Session recording | SQL storage | Works with any broker |
|------|:---:|:---:|:---:|:---:|:---:|
| **Aether** | Yes | Yes | Yes | Yes | Yes |
| MQTT Explorer | No (client only) | Yes | No | No | Yes |
| Wireshark | Yes | No | No | Via pcap | Yes |
| `mosquitto_sub` | No (subscriber) | No | No | No | Mosquitto only |
| HiveMQ Control Center | Yes | Yes | No | No | HiveMQ only |

Aether is the only tool that captures traffic between *any* client and *any* broker while providing an MQTT-native UI, session-based recording, and a queryable SQLite backend.

That said, if you just need to subscribe to a topic and see the messages, use `mosquitto_sub`. If you need packet-level protocol analysis across many protocols, use Wireshark. Aether is for the middle ground: you're developing or debugging an MQTT system, you need to see the full traffic picture, and you want to be able to search, filter, rewind, and replay.

## Security

- **Constant-time API key comparison** — prevents timing side-channel attacks on Bearer token and WebSocket auth
- **TLS with certificate validation** — rustls 0.23, supports client certificate verification
- **Input sanitization** — Content-Disposition header values sanitized against CRLF injection; alert webhook fields stripped of CR/LF
- **Credential redaction** — alert webhook URLs logged without userinfo
- **No unsafe Rust** — entire codebase is safe Rust
- **Dependency hygiene** — `cargo audit` gated in CI; six advisories are ignored in `.cargo/audit.toml`, all in dev-only or optional dependencies not linked into shipped binaries

See [docs/SECURITY_REVIEW.md](docs/SECURITY_REVIEW.md) for the full assessment.

---

## Running tests

```bash
cargo test --release
```

Requires `mosquitto` on PATH for integration tests (`brew install mosquitto`).

---

## License

MIT OR Apache-2.0, at your option. See [LICENSE-MIT](LICENSE-MIT) and [LICENSE-APACHE](LICENSE-APACHE).

---

## Documentation

- **[Architecture](docs/developer/ARCHITECTURE.md)** — Hot path, concurrency model, and module layout
- **[CLI Flags Reference](docs/user/CLI_FLAGS.md)** — All command-line flags and YAML options
- **[HTTP API Reference](docs/user/HTTP_API.md)** — Full REST API documentation
- **[Recording Sessions](docs/user/SESSIONS.md)** — Session-based event grouping and exports
- **[TLS Configuration & Testing](docs/guides/TLS_TESTING.md)** — TLS termination, upstream TLS, mTLS, and test certs
- **[Docker & Kubernetes Deployment](docs/guides/DOCKER_DEPLOYMENT.md)** — Docker Compose, container build, and Helm chart
- **[WebSocket Capture Client](docs/guides/WEBSOCKET_CAPTURE_CLIENT.md)** — Live WebSocket event stream client
- **[Performance Benchmarking](docs/guides/BENCHMARKING.md)** — Reproducing throughput and latency benchmarks
- **[Security Architecture](docs/SECURITY_REVIEW.md)** — TLS, auth, sanitization, and operational security
