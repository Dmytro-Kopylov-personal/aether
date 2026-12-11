# Security Architecture & Controls

Overview of Aether's security posture across transport security, authentication, input handling, dependency hygiene, and deployment guidance.

---

## Transport Security (TLS)

- **Pure-Rust TLS** — Built on `rustls` 0.23 with the `aws-lc-rs` crypto provider and `rustls-pki-types` for PEM parsing (no OpenSSL runtime dependency).
- **Client-facing TLS** — Supports TLS termination (`--tls-enabled`, `--tls-cert`, `--tls-key`) and optional mutual TLS client certificate verification against a CA bundle (`--tls-ca`, `--tls-client-verification`).
- **Upstream TLS** — Supports TLS to the backend broker (`--backend-tls-enabled`) using either a custom CA (`--backend-tls-ca`) or Mozilla's root certificates (`webpki-roots`). Certificate verification can be skipped only for local testing via `--backend-tls-insecure`.

---

## Authentication

- **HTTP API** — Optional Bearer token (`Authorization: Bearer <api-key>`) configured via `--api-key` or `--api-key-file`. `/api/health` remains unauthenticated for liveness probes.
- **WebSocket stream** — Optional `?token=<api-key>` query parameter authentication when `--api-key` is configured.
- **Constant-time comparison** — Both HTTP and WebSocket auth verify tokens with byte-level XOR constant-time comparison (`src/util.rs::constant_time_eq`) to prevent timing side-channels.
- **Default behavior** — Authentication is disabled when `--api-key` is unset (intended for trusted localhost / private dev networks). Always enable `--api-key` or `--api-key-file` on shared networks.

---

## Input Handling & Memory Safety

- **No `unsafe` Rust** — The entire Aether codebase is safe Rust.
- **MQTT packet parsing** — Zero-copy parsing via `mqttbytes` with checked remaining-length decoding, continuously fuzzed across 5 `cargo-fuzz` targets (`fuzz/`).
- **SQLite queries** — Parameterized queries via `rusqlite` (`?` placeholders); user input is never interpolated into SQL strings.
- **Export sanitization** — `Content-Disposition` filenames strip CR, LF, quotes, backslashes, and control characters (`sanitize_filename_component`). CSV exports escape leading `=`, `+`, `-`, `@`, `\t`, `\r` cells to prevent spreadsheet formula injection.
- **Alert webhooks** — Payload string fields strip CR/LF before serialization (`Alert::sanitize`), and webhook URLs have userinfo credentials redacted before logging (`redact_url_credentials`).
- **External hooks** — Spawned directly without a shell (`tokio::process::Command`), bounded by per-hook `timeout_secs` with `kill_on_drop(true)`.
- **JSON Schema validation** — Optional, passive payload validation via `jsonschema` 0.18; never blocks or modifies wire traffic.

---

## Resource Limits & Resilience

- **Connection limiting** — Concurrent client connections are bounded by a semaphore (`--max-connections`, default `10000`).
- **Bounded channels** — All internal queues use explicit bounded capacities to prevent unbounded memory growth under burst load.
- **Graceful shutdown** — Handles `SIGINT`/`SIGTERM`, draining in-flight connections within `shutdown_timeout_secs` (default 30 s).

---

## Dependency & CI Hygiene

| Crate | Version | Role |
|-------|---------|------|
| `rustls` | 0.23 | TLS (aws-lc-rs provider) |
| `tokio-rustls` | 0.26 | Async TLS streams |
| `rusqlite` | 0.43 | Bundled SQLite storage |
| `axum` | 0.7 | HTTP API & embedded UI server |
| `tokio-tungstenite` | 0.24 | WebSocket event streaming |
| `mqttbytes` | 0.6 | Zero-copy MQTT packet parsing |
| `jsonschema` | 0.18 | Optional JSON payload validation |
| `reqwest` | 0.12 | S3 / webhook HTTP client (`rustls-tls`) |

- **`cargo audit`** runs on every push and PR in `.github/workflows/ci.yml`. Accepted dev-only advisories (affecting test dependencies not linked into shipped binaries) are documented in [`.cargo/audit.toml`](../.cargo/audit.toml).
- **Continuous fuzzing** runs smoke targets on PRs/pushes and deep 1-hour runs weekly in `.github/workflows/fuzz.yml`.

---

## Operational Recommendations

- **Secrets management** — Prefer `--api-key-file`, environment variables, or a restricted config file over passing secrets as CLI flags (which are visible in `/proc/<pid>/cmdline`).
- **Sensitive traffic** — Captured payloads, SQLite databases, and session exports may contain sensitive telemetry or credentials. Restrict file permissions and protect S3 buckets accordingly.
- **Exposure** — Aether is designed for local development and trusted internal networks. If exposing the HTTP/WebSocket endpoints across untrusted networks, place them behind a TLS reverse proxy with rate limiting.

For vulnerability reporting, see [SECURITY.md](../SECURITY.md).

---

## Related Documentation

- [TLS Configuration & Testing](guides/TLS_TESTING.md)
- [Architecture](developer/ARCHITECTURE.md)
- [README](../README.md)
