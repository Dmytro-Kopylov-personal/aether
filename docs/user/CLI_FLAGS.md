# Aether CLI Flags Reference

Complete reference for all command-line flags.

## Quick Reference

```bash
aether --help
```

## Configuration

### `-c, --config <PATH>`
Load configuration from a YAML file. CLI arguments override config file values.

**Config file format (all fields):**
```yaml
# Core
proxy_port: 1883
backend_host: localhost
backend_port: 1884
backend_addresses: []
max_connections: 10000
api_key: null
shutdown_timeout_secs: 30

# TLS
tls_enabled: false
tls_cert_path: null
tls_key_path: null
tls_ca_path: null
tls_client_verification: false
backend_tls_enabled: false
backend_tls_ca_path: null
backend_tls_insecure: false

# Event capture
enable_events: false
events_file: null
events_websocket_enabled: false
events_websocket_port: null
capture_topic_filter: null

# SQLite
sqlite_enabled: false
sqlite_path: aether.db
sqlite_retention_days: 7

# Retention
retention_rules:
  - topic: "sensors/#"
    retention_days: 30
retention_default_days: 7

# HTTP
http_port: null
http_ui_dir: null

# Schema validation
schema_dir: null

# Hooks
hooks: []
hooks_file: null

# Cloud storage (S3)
s3_endpoint: null
s3_bucket: null
s3_access_key: null
s3_secret_key: null
s3_region: null
s3_auto_export: false

# Alerting
alert_webhook_url: null

# Performance
metrics_port: null
disable_stats: false
log_format: text
packet_batch_min: 1
packet_batch_max: 10
packet_batch_base: 10
packet_batch_timeout_ms: 1
packet_batch_adaptive: false

# Reconnect
backend_reconnect_enabled: true
backend_reconnect_max_retries: 10
backend_reconnect_initial_backoff_ms: 100
backend_reconnect_max_backoff_ms: 30000
```

## Proxy

### `--proxy-port <PORT>`
Incoming MQTT client port. **Default:** `1883`

### `--backend-host <HOST>`
Backend MQTT broker hostname. **Default:** `localhost`

### `--backend-port <PORT>`
Backend MQTT broker port. **Default:** `1884`

### `--backend-addresses <ADDR,...>`
Additional backend addresses for failover. Comma-separated `host:port` pairs.
**Example:** `--backend-addresses broker2:1883,broker3:1883`

## Authentication

### `--api-key <KEY>`
API key for HTTP API and WebSocket authentication. When set, clients must provide
`Authorization: Bearer <key>` for HTTP or `?token=<key>` for WebSocket.
Uses constant-time comparison to prevent timing side-channel attacks.
**Recommendation:** Use a long random key, preferably set via environment variable
rather than CLI flag (CLI args are visible in `/proc/pid/cmdline`).

### `--api-key-file <PATH>`
Read the API key from a file instead of a CLI argument. Useful with
Docker/Kubernetes secrets.

## Event Capture

### `--enable-events`
Enable event emission. Required for file, WebSocket, or SQLite capture.

### `--events-file <PATH>`
Write events to a JSONL file. **Example:** `--enable-events --events-file capture.jsonl`

### `--events-websocket-enabled`
Enable WebSocket event streaming for the real-time UI.

### `--events-websocket-port <PORT>`
WebSocket server port. **Default:** auto-assigned (printed at startup)

### `--capture-topic-filter <FILTER>`
Only capture events matching this MQTT topic filter. Supports `+` (single-level) and `#` (multi-level) wildcards.
**Example:** `--capture-topic-filter "sensors/+/temperature"` captures only temperature sensor topics.

## SQLite Storage

### `--sqlite-enabled`
Persist events to SQLite with indexed queries.

### `--sqlite-path <PATH>`
SQLite database path. **Default:** `aether.db`

### `--sqlite-retention-days <DAYS>`
Auto-delete events older than N days. `0` = keep forever. **Default:** `7`

## Retention

### `--retention-rules <RULE,...>`
Per-topic retention overrides: comma-separated `"topic=days"` pairs. Topics not
covered by a rule use `--retention-default-days`.
**Example:** `--retention-rules "sensors/#=30,debug/#=1"`

### `--retention-default-days <DAYS>`
Default retention days for topics not covered by any `--retention-rules` entry.
**Default:** `7`

## HTTP API + UI

### `--http-port <PORT>`
Start HTTP API server and serve the UI. Requires `--sqlite-enabled`.

### `--http-bind <ADDR>`
Bind address for the HTTP API and UI server. **Default:** `127.0.0.1` (set `0.0.0.0` for Docker/LAN exposure).

### `--http-ui-dir <PATH>`
Directory containing custom static UI files. **Default:** embedded UI compiled into the binary.

## Recording Sessions

Session management is available when both `--http-port` and `--sqlite-enabled` are set.
Sessions allow grouping captured MQTT events into named, time-bounded recordings.

See [Sessions](SESSIONS.md) for the full guide and [HTTP API](HTTP_API.md) for endpoint reference.

## Schema Validation

### `--schema-dir <PATH>`
Directory containing JSON schemas for MQTT payload validation. Schemas are flat
files named by topic pattern: `/` is written as `_` and `#` is the multi-level
wildcard (`sensors_temperature.json` matches `sensors/temperature`;
`sensors_#.json` matches any topic under `sensors/`). Exact matches take
priority over `#` wildcards.
Validation failures are logged at WARN level and emitted as `Validation` event kind — traffic is never blocked.

## Hooks

### `--hooks-file <PATH>`
YAML file containing hook definitions. Merged with inline `hooks` from the main config file.

Hook format:
```yaml
hooks:
  - name: "my-hook"
    trigger: "session_start"   # session_start | session_stop | alert | export | topic_publish
    command: "notify.sh"
    args: ["--verbose"]
    timeout_secs: 30
    topic_filter: "sensors/#"  # Optional, only for topic_publish trigger
```

Hooks run via direct process spawn (no shell), so `args` are passed verbatim;
use `command: "sh"` with `args: ["-c", "..."]` for shell expansion.

Context is passed via environment variables: `AETHER_HOOK_EVENT` always;
`AETHER_SESSION_ID`, `AETHER_SESSION_NAME`, `AETHER_SESSION_DESCRIPTION` for
session triggers; `AETHER_ALERT_TYPE`, `AETHER_ALERT_DETAILS` for `alert`;
`AETHER_TOPIC` for `topic_publish`; `AETHER_FORMAT` for `export`.

## Cloud Storage (S3/MinIO)

### `--s3-endpoint <URL>`
S3-compatible endpoint URL. **Example:** `https://s3.amazonaws.com`

### `--s3-bucket <NAME>`
S3 bucket name for export uploads.

### `--s3-access-key <KEY>`
AWS/S3 access key. **Recommendation:** Use environment variable or config file instead of CLI flag.

### `--s3-secret-key <KEY>`
AWS/S3 secret key. **Recommendation:** Use environment variable or config file instead of CLI flag.

### `--s3-region <REGION>`
AWS region. **Example:** `us-east-1`

### `--s3-auto-export`
Automatically upload session exports to S3 when a session is exported.

## Alerting

### `--alert-webhook-url <URL>`
HTTP or HTTPS webhook URL for critical alerts (broker disconnect, reconnect failure, TLS errors).
Alerts are sent as rate-limited, fire-and-forget JSON POST requests with a 5 s timeout.

## TLS

### `--tls-enabled`
Enable TLS for client connections. Requires `--tls-cert` and `--tls-key`.

### `--tls-cert <PATH>`
TLS server certificate (PEM).

### `--tls-key <PATH>`
TLS server private key (PEM).

### `--tls-ca <PATH>`
CA certificate for client certificate verification.

### `--tls-client-verification`
Require client certificates. Requires `--tls-ca`.

## Upstream TLS (Proxy → Broker)

### `--backend-tls-enabled`
Enable TLS for backend broker connections.

### `--backend-tls-ca <PATH>`
CA certificate for broker verification.

### `--backend-tls-insecure`
Skip broker certificate verification (testing only). Uses a custom certificate verifier that accepts all certificates.

## Performance

### `--max-connections <N>`
Maximum concurrent connections. **Default:** `10000`

### `--disable-stats`
Disable per-connection stats for maximum throughput.

### `--metrics-port <PORT>`
Expose Prometheus `/metrics` endpoint.

### `--metrics-bind <ADDR>`
Bind address for the Prometheus metrics server. **Default:** `127.0.0.1` (set `0.0.0.0` for Docker/Kubernetes scraping).

### `--log-format <format>`
Log format: `text` or `json`. **Default:** `text`

### `--packet-batch-min <N>`
Minimum packets per backend batch. **Default:** `1`

### `--packet-batch-max <N>`
Maximum packets per backend batch. **Default:** `10`

### `--packet-batch-base <N>`
Base batch size for adaptive batching. **Default:** `10`

### `--packet-batch-adaptive`
Enable adaptive packet batching. **Default:** disabled

Additional tuning knobs (`shutdown_timeout_secs`, `backend_reconnect_*`, `packet_batch_timeout_ms`) are available via config file only.

## Usage Examples

### Basic Proxy
```bash
aether
aether --proxy-port 1883 --backend-port 1883
```

### With File Capture
```bash
aether --enable-events --events-file capture.jsonl
```

### With WebSocket Streaming
```bash
aether --enable-events --events-websocket-enabled
```

### With SQLite + HTTP API + UI
```bash
aether --enable-events \
  --sqlite-enabled \
  --sqlite-path capture.db \
  --sqlite-retention-days 7 \
  --http-port 8080
```

### With TLS
```bash
aether --tls-enabled --tls-cert server.crt --tls-key server.key
```

### With Schema Validation
```bash
aether --enable-events --sqlite-enabled --http-port 8080 \
  --schema-dir ./schemas
```

### With Cloud Storage
```bash
aether --enable-events --sqlite-enabled --http-port 8080 \
  --s3-endpoint https://s3.amazonaws.com \
  --s3-bucket aether-sessions \
  --s3-access-key "$AWS_ACCESS_KEY_ID" \
  --s3-secret-key "$AWS_SECRET_ACCESS_KEY" \
  --s3-region us-east-1 \
  --s3-auto-export
```

### With Hooks
```bash
aether --enable-events --sqlite-enabled --http-port 8080 \
  --hooks-file hooks.yaml
```

### Full-Featured (Secure)
```bash
export AETHER_API_KEY=$(openssl rand -hex 32)

aether \
  --proxy-port 1883 \
  --backend-host mqtt.example.com \
  --backend-port 8883 \
  --api-key "$AETHER_API_KEY" \
  --tls-enabled --tls-cert server.crt --tls-key server.key \
  --backend-tls-enabled --backend-tls-ca broker-ca.crt \
  --enable-events \
  --sqlite-enabled --sqlite-retention-days 30 \
  --http-port 8080 \
  --metrics-port 9090 \
  --schema-dir ./schemas \
  --hooks-file hooks.yaml \
  --alert-webhook-url http://alerts.internal:9000/hook
```

## Flag Precedence

1. CLI arguments (highest)
2. Config file (`--config`)
3. Defaults (lowest)

## Security notes

- **Secrets**: API key, S3 access/secret keys, and alert webhook URLs should be set via environment variables or config file rather than CLI flags. CLI arguments are visible to all users via `/proc/pid/cmdline`.
- **API key**: When `--api-key` is set, both HTTP API and WebSocket require authentication. The key comparison is constant-time to prevent timing attacks.
- **Logging**: Credential-carrying URLs (alert webhook with `user:password@host`) are automatically redacted in log output.
