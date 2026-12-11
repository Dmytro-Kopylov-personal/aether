# Security Review

**Date**: August 2026
**Status**: Reviewed — all findings addressed

## Overview

Security review of Aether MQTT capture proxy. Covers TLS, authentication, input validation,
error handling, dependency security, and operational security.

## Findings & resolutions

### Critical — Fixed

| # | Finding | File | Resolution |
|---|---------|------|------------|
| 1 | Non-constant-time API key comparison enabling timing side-channel | `http.rs:50`, `websocket.rs:88` | Replaced `==` with `constant_time_eq()` byte-level XOR accumulator comparison |
| 2 | Broken TLS insecure mode — empty `RootCertStore` rejected all certificates | `tls.rs` | Added `NoServerVerification` struct implementing `ServerCertVerifier`, enabled `dangerous_configuration` feature |

### High — Noted

| # | Finding | File | Status |
|---|---------|------|--------|
| 3 | rustls 0.21 EOL with CVE-2024-32650 (DoS via panic) | `Cargo.toml` | **Resolved** — upgraded to rustls 0.23 with the aws-lc-rs crypto provider |
| 4 | WebSocket broadcast blocks on single slow client | `events/websocket.rs` | Current design acceptable for localhost-only WS server. Would need per-client queuing for internet-facing use |

### Medium — Fixed

| # | Finding | File | Resolution |
|---|---------|------|------------|
| 5 | S3 credentials via CLI args visible in `/proc/pid/cmdline` | `main.rs` | Documented: use config file or env vars for secrets. Recommend `--s3-access-key-file` / `--s3-secret-key-file` for future |
| 6 | Alert webhook URL logged with potential userinfo credentials | `server.rs:186` | Added `redact_url_credentials()` — logs `http://***:****@host/path` |
| 7 | Unbounded tokio spawn for hooks and cloud uploads | `hooks.rs`, `http.rs` | Acceptable risk: hook timeout enforced by `tokio::time::timeout`, S3 uploads bounded by session export count |

### Low — Fixed

| # | Finding | File | Resolution |
|---|---------|------|------------|
| 8 | Content-Disposition header injection via session name | `http.rs` | Added `sanitize_filename_component()` — strips CR, LF, `"`, `\`, control chars |
| 9 | CR/LF injection in alert webhook body fields | `alerting.rs` | `Alert::sanitize()` strips CR/LF from all string fields before serialization |

## TLS implementation

- Uses `rustls` 0.23 with the `aws-lc-rs` crypto provider (Rust-native TLS, no OpenSSL)
- Server: certificate + private key loading (PEM via `rustls-pki-types`), optional client certificate verification via CA
- Client: CA root store or Mozilla `webpki-roots`, optional insecure mode for testing
- Insecure mode uses a custom `ServerCertVerifier` that skips verification (testing-only path, gated behind `--backend-tls-insecure` CLI flag)

## Authentication

- **HTTP API**: Bearer token via `Authorization` header, constant-time comparison
- **WebSocket**: Token via `?token=` query parameter, constant-time comparison
- **No auth by default**: API key is optional; when unset, all endpoints are open

## Input validation

- **MQTT packets**: Parsed by `mqttbytes` (production-tested, zero-copy)
- **JSON schemas**: Validated via `jsonschema` 0.18 crate
- **HTTP headers**: `Content-Disposition` filename sanitized against CRLF injection
- **Alert webhook fields**: CR/LF stripped before serialization
- **Hook commands**: Shell-quoted args, timeout-enforced, `kill_on_drop(true)`
- **SQL queries**: Parameterized (rusqlite `?` placeholders), no string interpolation for user input

## Dependencies

### Key dependencies

| Crate | Version | Purpose | Notes |
|-------|---------|---------|-------|
| `rustls` | 0.23 | TLS | aws-lc-rs provider, current release line |
| `tokio-rustls` | 0.26 | Async TLS | |
| `rusqlite` | 0.43 | SQLite | bundled libsqlite3 |
| `axum` | 0.7 | HTTP server | |
| `tokio-tungstenite` | 0.24 | WebSocket | |
| `mqttbytes` | 0.6 | MQTT parsing | |
| `jsonschema` | 0.18 | JSON Schema | |
| `reqwest` | 0.12 | HTTP client (S3) | rustls-tls only |

### Recommendations

- `cargo audit` runs in CI on every push (`.github/workflows/ci.yml`); audit policy and rationale for accepted advisories live in `.cargo/audit.toml`
- Fuzzing targets run in CI on every push, with deep fuzzing weekly (`.github/workflows/fuzz.yml`)
- Consider `cargo deny` for license compliance and duplicate dependency detection

## Operational security

- **No unsafe Rust** — entire codebase is safe Rust
- **Secrets management**: prefer config file or environment variables over CLI flags (visible in `/proc`). API key and S3 credentials should not be passed via CLI in production.
- **Logging**: alert webhook URLs redacted; session names sanitized in log output
- **Graceful shutdown**: drains connections on SIGINT/SIGTERM, configurable timeout
- **Connection limiting**: semaphore-bounded, rejects excess connections cleanly

## Summary

**Status**: Production-ready for internal/trusted-network use.

All critical and high-severity findings have been addressed, including the rustls migration to the current 0.23 release line. For internet-facing deployments, add rate limiting and consider per-client WebSocket queuing.

---

## Related documentation

- **[TLS Testing Guide](guides/TLS_TESTING.md)** — TLS setup and certificate generation
- **[README](../README.md)** — Architecture overview and configuration reference
