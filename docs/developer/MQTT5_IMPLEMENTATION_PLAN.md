# MQTT 5.0 Implementation Plan

> **Historical document.** MQTT 5.0 capture support has since been implemented
> (user properties, content type, correlation data, reason codes). Kept for reference.

**Date**: January 2025  
**Status**: Implemented  
**Target Version**: v0.2.0

---

## Overview

This document outlines the plan to fully implement MQTT 5.0 support in the Aether proxy. Currently, the codebase has partial MQTT 5.0 infrastructure but defaults to MQTT 3.1.1.

---

## Current State Analysis

### ✅ What's Already Implemented

1. **Protocol Version Detection**
   - `ProtocolVersion` enum (V311, V5)
   - `detect_from_connect()` method
   - Protocol version tracking in connections

2. **Unified Packet Structure**
   - `UnifiedPacket` enum supporting both v4 and v5
   - `parse()` and `parse_auto()` methods
   - Basic packet type detection

3. **Basic Write Support**
   - `write_unified_packet()` function
   - Support for most MQTT 5.0 packet types
   - Note: AUTH packet is commented out

4. **Event System**
   - Protocol version tracking in events
   - MQTT events work with both versions

### ❌ What's Missing

1. **Backend Forwarder**
   - Still uses `mqttbytes::v4::Packet` directly
   - Doesn't handle MQTT 5.0 packets from backend
   - No protocol version negotiation with backend

2. **Connection Handling**
   - Defaults to MQTT 3.1.1 on detection failure
   - No MQTT 5.0-specific connection properties handling
   - No user properties support

3. **MQTT 5.0 Features**
   - User Properties (key-value pairs)
   - Message Expiry Interval
   - Topic Aliases
   - Subscription Identifiers
   - Request/Response Pattern
   - Reason Codes (enhanced error reporting)
   - AUTH packet support

4. **Protocol Negotiation**
   - No downgrade handling (5.0 → 3.1.1)
   - No upgrade handling (3.1.1 → 5.0)
   - No version mismatch error handling

5. **Testing**
   - No MQTT 5.0 integration tests
   - No MQTT 5.0 feature tests

---

## Implementation Phases

### Phase 1: Core MQTT 5.0 Support

**Goal**: Full bidirectional MQTT 5.0 packet forwarding

#### 1.1 Update Backend Forwarder

**Tasks**:
- [ ] Replace `mqttbytes::v4::Packet` with `UnifiedPacket` in `BackendForwarder`
- [ ] Update `read_packet()` to use `UnifiedPacket::parse_auto()`
- [ ] Update `send_packet()` to use `write_unified_packet()`
- [ ] Track protocol version in `BackendForwarder`
- [ ] Handle protocol version mismatch between client and backend

**Files to Modify**:
- `src/proxy/forwarder.rs`

**Estimated Effort**: 4-6 hours

#### 1.2 Protocol Version Negotiation

**Tasks**:
- [ ] Detect backend broker's supported MQTT version
- [ ] Handle version mismatch (client 5.0, backend 3.1.1)
- [ ] Handle version mismatch (client 3.1.1, backend 5.0)
- [ ] Add configuration for version preference

**Files to Modify**:
- `src/proxy/forwarder.rs`
- `src/proxy/connection.rs`
- `src/config.rs`

**Estimated Effort**: 6-8 hours

#### 1.3 Connection Properties

**Tasks**:
- [ ] Parse and forward CONNECT properties
- [ ] Parse and forward CONNACK properties
- [ ] Handle session expiry interval
- [ ] Handle maximum packet size
- [ ] Handle receive maximum
- [ ] Handle maximum topic alias

**Files to Modify**:
- `src/proxy/connection.rs`
- `src/proxy/forwarder.rs`
- `src/proxy/protocol.rs` (add property helpers)

**Estimated Effort**: 8-10 hours

---

### Phase 2: MQTT 5.0 Features

**Goal**: Support key MQTT 5.0 features

#### 2.1 User Properties

**Tasks**:
- [ ] Extract user properties from packets
- [ ] Forward user properties transparently
- [ ] Add user properties to event system
- [ ] Document user properties in events

**Files to Modify**:
- `src/proxy/protocol.rs` (add user properties helpers)
- `src/proxy/connection.rs` (extract and forward)
- `src/events/schema.rs` (add user properties to MqttEvent)

**Estimated Effort**: 4-6 hours

#### 2.2 Message Expiry Interval

**Tasks**:
- [ ] Track message expiry interval in PUBLISH packets
- [ ] Forward expiry interval to backend
- [ ] Handle expired messages (optional: drop or forward with expiry)
- [ ] Add expiry tracking to events

**Files to Modify**:
- `src/proxy/protocol.rs`
- `src/proxy/connection.rs`
- `src/events/schema.rs`

**Estimated Effort**: 3-4 hours

#### 2.3 Topic Aliases

**Tasks**:
- [ ] Track topic aliases per connection
- [ ] Map topic aliases (client → proxy → backend)
- [ ] Handle topic alias maximum
- [ ] Support bidirectional topic aliases

**Files to Modify**:
- `src/proxy/connection.rs` (add topic alias mapping)
- `src/proxy/protocol.rs` (add topic alias helpers)

**Estimated Effort**: 6-8 hours

#### 2.4 Subscription Identifiers

**Tasks**:
- [ ] Extract subscription IDs from SUBSCRIBE packets
- [ ] Forward subscription IDs to backend
- [ ] Track subscription IDs in SUBACK
- [ ] Add subscription IDs to events

**Files to Modify**:
- `src/proxy/protocol.rs`
- `src/proxy/connection.rs`
- `src/events/schema.rs`

**Estimated Effort**: 3-4 hours

---

### Phase 3: Advanced Features

**Goal**: Support advanced MQTT 5.0 features

#### 3.1 Request/Response Pattern

**Tasks**:
- [ ] Support Response Topic property
- [ ] Support Correlation Data property
- [ ] Forward request/response metadata
- [ ] Document request/response in events

**Files to Modify**:
- `src/proxy/protocol.rs`
- `src/proxy/connection.rs`
- `src/events/schema.rs`

**Estimated Effort**: 4-6 hours

#### 3.2 Reason Codes

**Tasks**:
- [ ] Extract and forward reason codes
- [ ] Map MQTT 3.1.1 return codes to MQTT 5.0 reason codes
- [ ] Add reason codes to events
- [ ] Handle enhanced error reporting

**Files to Modify**:
- `src/proxy/protocol.rs` (add reason code mapping)
- `src/proxy/connection.rs`
- `src/events/schema.rs`

**Estimated Effort**: 4-6 hours

#### 3.3 AUTH Packet Support

**Tasks**:
- [ ] Implement AUTH packet parsing
- [ ] Implement AUTH packet writing
- [ ] Handle enhanced authentication flow
- [ ] Support authentication challenge/response

**Files to Modify**:
- `src/proxy/protocol.rs` (uncomment and complete AUTH)
- `src/proxy/connection.rs`
- `src/proxy/forwarder.rs`

**Estimated Effort**: 6-8 hours

---

### Phase 4: Testing and Validation

**Goal**: Comprehensive MQTT 5.0 testing

#### 4.1 Integration Tests

**Tasks**:
- [ ] MQTT 5.0 basic connectivity test
- [ ] MQTT 5.0 publish/subscribe test
- [ ] Protocol version negotiation test
- [ ] Version mismatch handling test
- [ ] User properties forwarding test
- [ ] Topic alias test
- [ ] Message expiry test

**Files to Create**:
- `tests/integration/proxy_mqtt5_test.rs`

**Estimated Effort**: 8-10 hours

#### 4.2 Feature Tests

**Tasks**:
- [ ] User properties test
- [ ] Topic alias test
- [ ] Subscription ID test
- [ ] Message expiry test
- [ ] Request/response test
- [ ] AUTH packet test

**Files to Create**:
- `tests/integration/proxy_mqtt5_features_test.rs`

**Estimated Effort**: 6-8 hours

#### 4.3 Performance Tests

**Tasks**:
- [ ] MQTT 5.0 throughput benchmark
- [ ] Compare MQTT 3.1.1 vs 5.0 performance
- [ ] Measure overhead of MQTT 5.0 features

**Files to Create**:
- `tests/benchmark/mqtt5_performance.rs`

**Estimated Effort**: 4-6 hours

---

## Technical Design

### Protocol Version Handling

```rust
// Connection tracks protocol version
struct ConnectionState {
    client_version: ProtocolVersion,
    backend_version: ProtocolVersion,
    // ...
}

// Forwarder negotiates version with backend
impl BackendForwarder {
    async fn negotiate_version(&self, client_version: ProtocolVersion) -> Result<ProtocolVersion> {
        // Try client's version first
        // Fall back to 3.1.1 if backend doesn't support 5.0
        // Handle version mismatch appropriately
    }
}
```

### User Properties Handling

```rust
// Extract user properties from any packet
fn extract_user_properties(packet: &UnifiedPacket) -> Option<Vec<(String, String)>> {
    match packet {
        UnifiedPacket::V5(v5::Packet::Publish(p)) => p.properties.user_properties.clone(),
        UnifiedPacket::V5(v5::Packet::Connect(c)) => c.properties.user_properties.clone(),
        // ... handle all packet types
        _ => None,
    }
}
```

### Topic Alias Mapping

```rust
struct TopicAliasMap {
    client_to_proxy: HashMap<u16, String>,
    proxy_to_backend: HashMap<String, u16>,
    next_backend_alias: u16,
}

impl TopicAliasMap {
    fn map_topic(&mut self, client_alias: Option<u16>, topic: &str) -> Option<u16> {
        // Map client alias to backend alias
        // Track bidirectional mapping
    }
}
```

---

## Configuration

### New Configuration Options

```rust
pub struct Config {
    // ... existing fields ...
    
    /// Preferred MQTT protocol version (3.1.1 or 5.0)
    /// If client and backend support different versions, this determines preference
    pub mqtt_version_preference: Option<ProtocolVersion>,
    
    /// Maximum topic aliases per connection (MQTT 5.0)
    pub max_topic_aliases: Option<u16>,
    
    /// Enable MQTT 5.0 user properties in events
    pub capture_user_properties: bool,
    
    /// Enable MQTT 5.0 message expiry tracking
    pub track_message_expiry: bool,
}
```

---

## Migration Strategy

### Backward Compatibility

1. **Default Behavior**: Continue defaulting to MQTT 3.1.1 if version detection fails
2. **Gradual Rollout**: Support both versions simultaneously
3. **Feature Flags**: Make MQTT 5.0 features opt-in initially

### Testing Strategy

1. **Unit Tests**: Test protocol parsing/writing for both versions
2. **Integration Tests**: Test with real MQTT 5.0 brokers
3. **Compatibility Tests**: Test MQTT 3.1.1 clients with MQTT 5.0 backend
4. **Performance Tests**: Ensure no regression

---

## Dependencies

### Current
- `mqttbytes = "0.6"` - Already supports MQTT 5.0 via `v5` module

### No New Dependencies Required

The `mqttbytes` crate already provides full MQTT 5.0 support through the `v5` module.

---

## Estimated Timeline

### Phase 1: Core Support
- **Duration**: 2-3 weeks
- **Effort**: 18-24 hours

### Phase 2: Key Features
- **Duration**: 2-3 weeks
- **Effort**: 16-22 hours

### Phase 3: Advanced Features
- **Duration**: 2-3 weeks
- **Effort**: 14-20 hours

### Phase 4: Testing
- **Duration**: 2-3 weeks
- **Effort**: 18-24 hours

### **Total Estimated Time**: 8-12 weeks (66-90 hours)

---

## Success Criteria

### Phase 1 Complete When:
- ✅ MQTT 5.0 clients can connect and publish/subscribe
- ✅ MQTT 5.0 packets are correctly forwarded
- ✅ Protocol version negotiation works
- ✅ Basic integration tests pass

### Phase 2 Complete When:
- ✅ User properties are forwarded and captured
- ✅ Message expiry interval is handled
- ✅ Topic aliases work bidirectionally
- ✅ Subscription IDs are tracked
- ✅ Feature tests pass

### Phase 3 Complete When:
- ✅ Request/response pattern works
- ✅ Reason codes are properly mapped
- ✅ AUTH packets are supported
- ✅ All advanced feature tests pass

### Phase 4 Complete When:
- ✅ All integration tests pass
- ✅ Performance benchmarks show no regression
- ✅ Documentation is complete
- ✅ Ready for v0.2.0 release

---

## Risks and Mitigations

### Risk 1: Protocol Version Mismatch
**Mitigation**: Implement graceful downgrade/upgrade handling

### Risk 2: Performance Regression
**Mitigation**: Benchmark early and often, optimize property handling

### Risk 3: Complexity Increase
**Mitigation**: Keep code modular, add comprehensive tests

### Risk 4: Backend Broker Compatibility
**Mitigation**: Test with multiple MQTT 5.0 brokers (Mosquitto, EMQX, etc.)

---

## Documentation

### User Documentation
- [ ] MQTT 5.0 feature guide
- [ ] Configuration options for MQTT 5.0
- [ ] Migration guide from MQTT 3.1.1

### Developer Documentation
- [ ] MQTT 5.0 implementation details
- [ ] Protocol version handling
- [ ] Property handling guide

---

## Related Documentation

- **[MQTT 5.0 Specification](https://docs.oasis-open.org/mqtt/mqtt/v5.0/mqtt-v5.0.html)**
- **[mqttbytes v5 Documentation](https://docs.rs/mqttbytes/latest/mqttbytes/v5/)**
- **[Current Protocol Implementation](../src/proxy/protocol.rs)**

---

## Next Steps

1. **Review and Approve Plan**: Get stakeholder approval
2. **Set Up Development Branch**: Create `feature/mqtt5` branch
3. **Start Phase 1**: Begin with backend forwarder updates
4. **Iterate**: Complete phases sequentially with testing

---

**Status**: Ready for implementation  
**Priority**: High (requested feature)  
**Target Release**: v0.2.0
