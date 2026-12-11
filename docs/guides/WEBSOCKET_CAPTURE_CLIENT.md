# WebSocket Capture Client

A standalone example client ([examples/websocket_capture_client.rs](../../examples/websocket_capture_client.rs)) that connects to Aether's WebSocket event stream, receives JSON-encoded events in real time, and prints them or writes them to a JSONL file.

---

## Usage

First, start Aether with WebSocket event streaming enabled:

```bash
aether \
  --enable-events \
  --events-websocket-enabled \
  --events-websocket-port 9001
```

Then run the capture client:

```bash
# Save live events to a JSONL file
cargo run --example websocket_capture_client -- \
  --ws-url ws://127.0.0.1:9001 \
  --output events.jsonl

# Print events to stdout
cargo run --example websocket_capture_client -- \
  --ws-url ws://127.0.0.1:9001 \
  --print

# Both file and stdout
cargo run --example websocket_capture_client -- \
  --ws-url ws://127.0.0.1:9001 \
  --output events.jsonl \
  --print
```

When `--api-key` is configured on Aether, append `?token=<api-key>` to `--ws-url`.

### Defaults

- `--ws-url`: `ws://127.0.0.1:9001` (if `--events-websocket-port` is omitted on Aether, Aether binds an ephemeral port and logs it at startup)
- Output: stdout when `--output` is not specified

---

## Example JSONL Output

```json
{"timestamp":1769157758671027000,"connection_id":"127.0.0.1:59668","direction":"Inbound","kind":{"Mqtt":{"packet_type":"PUBLISH","topic":"sensors/temperature","qos":0,"payload_len":24,"payload":"{\"temp\":22.4}"}},"summary":"Received PUBLISH packet"}
{"timestamp":1769157758671028000,"connection_id":"127.0.0.1:59668","direction":"Inbound","kind":{"Connection":{"event":"connected"}},"summary":"Client connected"}
```

---

## File Transport vs. WebSocket Client

| Aspect | `--events-file` (File Transport) | `--events-websocket-enabled` + Client |
|--------|----------------------------------|---------------------------------------|
| **Format** | JSONL | JSON frames → JSONL / stdout |
| **Delivery** | Direct append in proxy | Real-time broadcast to subscribers |
| **Best for** | Unattended local archival | Live tailing, remote capture, custom consumers |

---

## Related Documentation

- [CLI Flags Reference](../user/CLI_FLAGS.md#event-capture)
- [HTTP API Reference](../user/HTTP_API.md)
- [Architecture](../developer/ARCHITECTURE.md)
