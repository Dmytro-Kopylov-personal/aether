# HTTP API Reference

Available when `--http-port` and `--sqlite-enabled` are set.

Base URL: `http://localhost:<http-port>`

## Authentication

When `--api-key` is configured, all endpoints except `/api/health` require:

```
Authorization: Bearer <api-key>
```

The API key comparison uses constant-time byte comparison to prevent timing side-channel attacks.

## Events

### `GET /api/events`
Query captured events.

**Query parameters:**

| Param | Type | Description |
|-------|------|-------------|
| `topic` | string | Topic filter (substring match) |
| `kind` | string | Event kind: `Mqtt`, `Transport`, `Connection`, `Tls`, `Validation` |
| `packet_type` | string | Packet type: `Publish`, `Connect`, `Subscribe`, etc. |
| `direction` | string | `inbound` or `outbound` |
| `from_ns` | u64 | Start time, nanosecond epoch |
| `to_ns` | u64 | End time, nanosecond epoch |
| `limit` | u32 | Max results (default 100, max 10000) |
| `offset` | u32 | Pagination offset |
| `sort` | string | `asc` or `desc` (default desc) |
| `connection_id` | string | Filter by connection |
| `session_id` | i64 | Filter by recording session |

**Response:**
```json
{
  "events": [
    {
      "id": 1,
      "timestamp_ns": 1700000000000000000,
      "connection_id": "127.0.0.1:54321",
      "direction": "inbound",
      "kind_type": "Mqtt",
      "packet_type": "Publish",
      "topic": "sensors/temp",
      "qos": 0,
      "payload_len": 24,
      "payload": "{\"value\":42.5}",
      "session_id": 1
    }
  ],
  "total": 1500,
  "limit": 100,
  "offset": 0
}
```

### `GET /api/events/:id`
Single event by ID.

### `GET /api/search`
Full-text search across topics and payloads.

**Query parameters:** `q` (required), `from_ns`, `to_ns`, `limit`, `session_id`.

## Topics

### `GET /api/topics`
List topics with event counts.

**Query parameters:** `from_ns`, `to_ns`

**Response:**
```json
{
  "topics": [
    { "topic": "sensors/temp", "count": 420, "last_seen_ns": 1700000000000000000 }
  ]
}
```

## Connections

### `GET /api/connections`
List unique connection IDs seen.

**Response:**
```json
{
  "connections": [
    {
      "connection_id": "127.0.0.1:54321",
      "first_seen_ns": 1700000000000000000,
      "last_seen_ns": 1700000000100000000,
      "event_count": 500,
      "topics_seen": 12
    }
  ]
}
```

## Stats

### `GET /api/stats`
Aggregate statistics.

**Query parameters:** `from_ns`, `to_ns`

**Response:**
```json
{
  "stats": {
    "total_events": 1500,
    "mqtt_events": 1400,
    "topics_count": 20,
    "connections_count": 3,
    "time_range_ns": { "from_ns": 1700000000000000000, "to_ns": 1700000000100000000 }
  }
}
```

## Sessions

Requires `--sqlite-enabled` and `--http-port`.

### `GET /api/sessions`
List all sessions, newest first.

**Response:**
```json
{
  "sessions": [
    {
      "id": 1,
      "name": "device-debug-001",
      "description": "Debugging thermostat issues",
      "tags": ["debug", "prod"],
      "created_at_ns": 1700000000000000000,
      "started_at_ns": 1700000001000000000,
      "stopped_at_ns": 1700000005000000000,
      "is_active": false,
      "event_count": 250
    }
  ]
}
```

### `POST /api/sessions`
Create a new session.

**Request body:**
```json
{
  "name": "device-debug-001",
  "description": "Optional description",
  "tags": ["debug", "prod"]
}
```

`name` is required. `description` and `tags` are optional.

**Response:** The created `Session` object (201).

### `GET /api/sessions/:id`
Get a single session by ID.

### `POST /api/sessions/:id/start`
Start recording on a session. Stops any currently active session first.
Fires `session_start` hooks.

**Response:**
```json
{ "status": "ok", "active_session_id": 1 }
```

### `POST /api/sessions/stop`
Stop the currently active session. Fires `session_stop` hooks.

**Response:**
```json
{ "status": "ok" }
```

### `DELETE /api/sessions/:id`
Delete a session. Events are preserved (their `session_id` becomes NULL). Active sessions cannot be deleted — stop them first.

**Response:**
```json
{ "status": "ok" }
```

### `GET /api/sessions/:id/export`
Download session events. Fires `export` hooks. If cloud storage is configured, the export is also uploaded to S3 in the background.

**Query parameters:**

| Param | Type | Description |
|-------|------|-------------|
| `format` | string | `jsonl` (default), `csv`, or `pcap` |

**Response:** File download with appropriate `Content-Type` and `Content-Disposition: attachment` header.

- `jsonl`: `application/x-ndjson`, filename `session-<id>-<name>.jsonl`
- `csv`: `text/csv`, filename `session-<id>-<name>.csv` — includes header row, formula injection protection
- `pcap`: `application/vnd.tcpdump.pcap`, filename `session-<id>-<name>.pcap` — libpcap format with reconstructed TCP streams

Session names are sanitized in the filename (CR, LF, quotes, backslashes, and control characters are stripped).

## Health

### `GET /api/health`
No authentication required.

```json
{ "status": "ok" }
```
