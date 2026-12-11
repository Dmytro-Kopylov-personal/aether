# MQTT Debug Proxy – Core Architecture & Required Functionality (v1.2)

## 1. Purpose

The MQTT Debug Proxy is a local, developer-focused diagnostic tool designed to sit transparently between MQTT clients and brokers. Its primary goal is to observe, analyze, and export MQTT traffic and transport-level events with minimal interference, enabling:

- Protocol-level debugging
- Performance analysis
- Client behavior inspection
- TLS handshake and certificate diagnostics
- UI-driven exploration of message flows

The proxy is explicitly not a broker replacement.

## 2. Design Principles

1. **Transparency** – Forward traffic with no semantic modification by default
2. **Determinism** – Parsed events represent actual wire behavior
3. **Isolation** – Transport, protocol, and UI concerns are decoupled
4. **Observability First** – Everything meaningful becomes an event
5. **Incremental Extensibility** – Features compose without rewrites

## 3. High-Level Architecture

```
Client
↓
[ Transport Layer ] ← TCP / TLS
↓
[ MQTT Framing & Parsing ]
↓
[ Proxy Core ]
↓
[ Event Emission Pipeline ]
↓
[ Event Transport ] → UI / Storage / Analysis
↓
---
[ Forwarding Layer ]
↓
Broker
```

## 4. Why a Proxy (Not a Broker Plugin)

A standalone proxy:

- Works with any broker
- Requires no broker extensions
- Can terminate TLS
- Can observe malformed or rejected packets
- Can replay or simulate failures

This makes it ideal for client-side debugging and learning.

## 5. MQTT Version Support Strategy

### 5.1 MQTT 3.1.1 vs MQTT 5.0

| Aspect | MQTT 3.1.1 | MQTT 5.0 |
| --- | --- | --- |
| Simplicity | High | Medium |
| Metadata | Minimal | Rich (properties) |
| Reason codes | No | Yes |
| Debug value | Medium | Very High |

### Decision:

- Implement a shared core framing layer
- Fully parse MQTT 5.0 packets
- Support MQTT 3.1.1 as a subset

MQTT 5.0 is the primary target due to its diagnostic richness.

## 6. Why Packets Must Be Parsed (Not Just Forwarded)

Parsing is required to:

- Understand control packet boundaries
- Correlate requests and responses
- Extract QoS, topics, properties
- Attribute latency and failures
- Generate meaningful UI timelines

A raw byte relay cannot provide these insights.

## 7. Connection Model

Each client connection becomes a connection context:

- Unique ID
- Client ID (once known)
- Protocol version
- Transport metadata
- Statistics

All packets and events are scoped to this context.

## 8. Packet Processing Pipeline

```
Bytes
↓
Frame Decode
↓
Packet Parse
↓
Validation
↓
Event Generation
↓
Forwarding
```

Forwarding always uses the original bytes unless explicitly configured otherwise.

## 9. Event-Driven Core

Everything observable becomes an event:

- MQTT packets
- Connection lifecycle
- Errors
- Transport-level activity (including TLS)

Events are:
- Immutable
- Timestamped
- Ordered per connection

## 10. Event Schema (Conceptual)

```
Event {
  timestamp
  connection_id
  direction (inbound | outbound)
  kind (mqtt | transport | tls | error)
  summary
  detail_ref
}
```

Heavy data is referenced, not copied.

## 11. Event Transport Out of the Proxy

The proxy produces a single internal event queue.

Supported transports (pluggable):

- In-process ring buffer (default)
- Shared memory
- Unix domain socket
- TCP / WebSocket
- File sink (JSONL / binary)

Transport is intentionally orthogonal to parsing.

## 12. UI Integration Model

The UI:

- Never parses MQTT
- Never touches sockets
- Consumes events only

This allows:

- GPU-accelerated rendering
- Timeline views
- Packet inspection panels
- Cross-connection analysis

## 13. High-Performance UI Considerations

UI design assumes:

- Tens of thousands of events
- Streaming updates
- Timeline scrubbing

Recommended stack characteristics:

- GPU-accelerated rendering (Metal / WebGPU)
- Batched draw calls
- Zero-copy event ingestion
- Virtualized lists

The proxy does no UI work.

## 14. Transport Layer Abstraction

All protocol logic operates on a generic byte stream:

```
TransportStream
  ← TcpStream
  ← TlsStream
```

This enables TLS without contaminating MQTT logic.

## 15. TLS Termination (Planned Capability)

TLS termination is a first-class but optional feature.

### 15.1 Goals

- Inspect encrypted MQTT traffic
- Emit TLS handshake diagnostics
- Support secure upstream connections

### 15.2 Non-Goals

- No silent MITM
- No PKI management
- No long-term secret storage

## 16. TLS Architecture

When enabled:

```
Client
↓ TLS
[ Proxy TLS Server ]
↓ Plain MQTT
[ Proxy Core ]
↓ Plain MQTT
[ Proxy TLS Client ]
↓ TLS
Broker
```

Client-side and upstream TLS are independent.

## 17. TLS Modes

- Client-side TLS termination
- Upstream TLS
- Full MITM (debug mode)

TLS is configured per listener.

## 18. TLS Configuration Model (Conceptual)

```
TlsConfig {
  enabled
  server_cert_path
  server_key_path
  ca_cert_path
  client_cert_path
  client_key_path
  verify_client
  verify_upstream
}
```

Configuration is static in v1.

## 19. TLS Events

TLS lifecycle emits events:

- Handshake start
- Handshake success (version, cipher)
- Handshake failure (reason)
- Certificate validation errors

TLS events appear in the same timeline as MQTT packets.

## 20. Performance Considerations

- TLS overhead limited to handshake
- No impact on steady-state parsing
- Event generation is bounded

Acceptable for diagnostic workloads.

## 21. Security Considerations

- TLS must be explicitly enabled
- User-supplied certificates only
- Private keys never exposed as events

## 22. Implementation Phases

**Phase 1** - Core proxy
- MQTT parsing
- Event pipeline
- TLS scaffolding (disabled)

**Phase 1.5** - Client-side TLS
- TLS events

**Phase 2** - Full MITM
- Certificate UX
- Persistent analysis

## 23. Why This Architecture Works

- Clean separation of concerns
- UI independence
- TLS without rewrites
- Scales from CLI to full GUI

This is a foundation for a commercial-grade Mac developer tool.

## 24. Final Note

The proxy is not just infrastructure — it is an **observability engine** for MQTT.

Designing transport, parsing, and events correctly at this stage avoids every hard rewrite later.
