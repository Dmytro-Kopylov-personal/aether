# Recording Sessions

Sessions allow grouping captured MQTT events into named, time-bounded recordings. Useful for debugging specific issues, isolating test runs, or segmenting traffic analysis.

## Requirements

Both `--http-port` and `--sqlite-enabled` must be set. Without these, the session API returns an error and the UI shows a notice.

## Concepts

- **Session**: A named container with optional description and tags. Has a lifecycle: created → started → stopped. Events captured while a session is active are tagged with its ID.
- **Active session**: At most one session is active at a time. Starting a new session automatically stops the currently active one.
- **Event preservation**: Deleting a session does not delete its events — their `session_id` simply becomes NULL.

## Lifecycle

![Aether Recording Session Lifecycle](../diagrams/session-workflow.svg)

1. **Create** — Name the session, optionally add a description and tags.
2. **Start** — Begins recording. All events flowing through the proxy get `session_id = <id>`.
3. **Stop** — Ends recording. The session's `stopped_at_ns` and `event_count` are set.
4. **Export** — Download session events as JSONL, CSV, or PCAP. Can auto-upload to cloud storage (S3/MinIO) when configured.
5. **Delete** — Remove the session record. Events stay in the database.

## Using the UI

1. Open the Aether UI (e.g. `http://localhost:8080`)
2. Switch to the **Sessions** tab
3. Fill in a name (required) and optionally description/tags
4. Click **+ Create Session**
5. Click **Start** on the session row — the header shows a pulsing REC indicator
6. Run your MQTT traffic
7. Click **Stop** or the header REC button
8. Click **Export** to download the session's events

## Using the API

```bash
# Create
curl -X POST localhost:8080/api/sessions \
  -H 'Content-Type: application/json' \
  -d '{"name":"debug-run-001","tags":["staging","thermostat"]}'

# Start recording
curl -X POST localhost:8080/api/sessions/1/start

# ... traffic flows ...

# Stop
curl -X POST localhost:8080/api/sessions/stop

# Export
curl localhost:8080/api/sessions/1/export > session-1.jsonl

# Delete
curl -X DELETE localhost:8080/api/sessions/1
```

## Filtering Events by Session

The events API accepts a `session_id` query parameter:

```bash
curl "localhost:8080/api/events?session_id=1&limit=50"
curl "localhost:8080/api/search?q=temperature&session_id=1"
```

## WebSocket Events

When a session is active, WebSocket event JSON includes `session_id`:

```json
{
  "timestamp": 1700000000000000000,
  "connection_id": "127.0.0.1:54321",
  "direction": "inbound",
  "kind": { "Mqtt": { "packet_type": "Publish", "topic": "sensors/temp", "qos": 0, "payload": "{\"value\":42.5}" } },
  "session_id": 1
}
```

When no session is active, `session_id` is absent from the event JSON.

## Using aetherctl

The `aetherctl` CLI provides session management without curl:

```bash
# Point at your Aether instance
export AETHER_SERVER=http://localhost:8080
export AETHER_API_KEY="your-api-key"

# Create and manage sessions
aetherctl sessions create --name "debug-run-001" --description "Thermostat debugging"
aetherctl sessions list
aetherctl sessions start 1
aetherctl sessions stop
aetherctl sessions export 1 --format csv
aetherctl sessions delete 1

# Compare two sessions
aetherctl sessions diff 1 2 --topic "sensors/#"
```

## Hooks Integration

Session events trigger external command hooks when configured:

- `session_start` — fires when a session is started (via UI or API)
- `session_stop` — fires when the active session is stopped
- `export` — fires when a session is exported

Hook context includes `AETHER_SESSION_ID`, `AETHER_SESSION_NAME`, `AETHER_SESSION_DESCRIPTION`, and `AETHER_FORMAT` (for exports).

## Auto-Export to Cloud Storage

When S3/MinIO cloud storage is configured with `--s3-auto-export`, exports are automatically uploaded to the configured bucket. The storage key format is `sessions/{id}/export.{format}`.

