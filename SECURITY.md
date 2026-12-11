# Security Policy

## Supported Versions

Aether has not reached 1.0 yet. Security fixes are released as patch releases of
the latest version on the `main` branch.

| Version | Supported          |
| ------- | ------------------ |
| 0.2.x   | :white_check_mark: |

## Reporting a Vulnerability

Please **do not** open a public issue for security vulnerabilities.

Report them privately using GitHub's
[Private Vulnerability Reporting](https://github.com/Dmytro-Kopylov-personal/aether/security/advisories/new)
feature. Include:

- Affected version(s)
- Steps to reproduce (minimal setup, config flags involved)
- Impact assessment

You can expect an initial response within a few days, and a coordinated
disclosure timeline once the issue is triaged. Please allow a reasonable
window for a fix to be released before disclosing details publicly.

## Scope

Security-sensitive areas of Aether include:

- **MQTT packet parsing** — malformed packets from clients or the upstream
  broker must never cause memory unsafety. These paths are continuously
  fuzzed (`fuzz/` targets, run in CI).
- **TLS handling** — certificate validation for clients and upstream brokers
  (rustls).
- **HTTP API** — the API key authentication and the events WebSocket.
- **Payload validation** — JSON Schema validation of captured payloads.

This project does **not** hold any secrets or user data itself; it is a
transparent proxy that captures traffic for debugging and testing. Treat
captured data as sensitive — including session exports and S3 uploads.

## Security Practices

- Dependency vulnerabilities are scanned with `cargo audit`
  (see `.cargo/audit.toml` for the audit policy and rationale for accepted
  advisories).
- Fuzzing targets run on every push and deep fuzzing runs weekly
  (`.github/workflows/fuzz.yml`).
- `cargo clippy --all-targets -- -D warnings` is enforced in CI.
