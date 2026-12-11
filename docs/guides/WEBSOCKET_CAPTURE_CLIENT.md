# WebSocket Capture Client

**Status**: ✅ Implemented

---

## Overview

A standalone client tool that connects to the proxy's WebSocket event stream, receives JSON-encoded events, and writes them to a JSONL file. Useful for testing and debugging.

---

## Usage

### Basic Usage

```bash
# Connect to WebSocket and save to file
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --output events.jsonl

# Print events to stdout
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --print

# Both file and stdout
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --output events.jsonl \
  --print
```

### Defaults

- **WebSocket URL**: `ws://127.0.0.1:9001` (if not specified)
- **Output**: stdout (if `--output` not specified)

The proxy assigns its WebSocket port automatically unless `--events-websocket-port`
is set; pass `--events-websocket-port 9001` to use the default URL.

---

## Use Cases

### 1. Testing WebSocket Streaming

```bash
# Terminal 1: Start proxy with WebSocket
cargo run -- \
  --enable-events \
  --events-websocket-enabled \
  --events-websocket-port 9001

# Terminal 2: Capture events to file
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --output captured_events.jsonl
```

### 2. Debugging Event Stream

```bash
# Print events as they arrive (useful for debugging)
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --print
```

### 3. Saving Events to a JSONL File

```bash
# Capture events and save to a JSONL file
cargo run --example websocket_capture_client -- \
  --ws-url ws://localhost:9001 \
  --output events.jsonl
```

---

## Example Output

### Console Output

```
Connecting to WebSocket: ws://127.0.0.1:9001
Connected! Receiving events...
Received 100 events...
Received 200 events...
...
Capture complete. Total events: 1234
Events saved to: events.jsonl
```

### File Output (JSONL format)

```json
{"timestamp":1769157758671027000,"connection_id":"127.0.0.1:59668","direction":"Inbound","kind":{"Mqtt":{"packet_type":"PUBLISH","topic":"test/capture","qos":0,"payload_len":24,"payload":"Hello from capture test!"}},"summary":"Received PUBLISH packet"}
{"timestamp":1769157758671028000,"connection_id":"127.0.0.1:59668","direction":"Inbound","kind":{"Connection":{"event":"connected"}},"summary":"Client connected"}
...
```

---

## Comparison with File Transport

| Feature | File Transport | WebSocket + Client |
|---------|---------------|-------------------|
| **Format** | JSON (text) | JSON (text) |
| **Real-time** | Async writes | Real-time stream |
| **Overhead** | File I/O in proxy | Separate process |
| **Use Case** | Low-performance, persistence | Testing, debugging |

### When to Use Each

**File Transport** (`--events-file`):
- Low-performance scenarios
- Simple persistence
- No external tools needed

**WebSocket + Capture Client**:
- Testing WebSocket streaming
- Debugging event stream
- Real-time monitoring with file backup

---

## Implementation Details

### How It Works

1. **Connect**: Establishes WebSocket connection to proxy
2. **Receive**: Receives text JSON messages
3. **Parse**: Parses JSON, pretty-prints each event line
4. **Write**: Writes JSON lines to file (JSONL format)
5. **Print**: Optionally prints to stdout

### Dependencies

- `tokio-tungstenite`: WebSocket client
- `serde_json`: JSON parsing
- `clap`: CLI argument parsing

---

## Related Documentation

- **[WEBSOCKET_STREAMING_IMPLEMENTATION.md](WEBSOCKET_STREAMING_IMPLEMENTATION.md)** - WebSocket server implementation
- **[PACKET_CAPTURE_GUIDE.md](PACKET_CAPTURE_GUIDE.md)** - File-based capture guide
