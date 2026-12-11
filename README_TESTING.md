# Aether Testing Guide

## Quick Start

Run all tests:
```bash
cargo test
```

Run with output:
```bash
cargo test -- --nocapture
```

Run specific test:
```bash
cargo test test_proxy_passthrough
```

Verify all tests pass:
```bash
./scripts/verify_tests.sh
```

## Test Structure

### Unit Tests
Located in `src/` files with `#[cfg(test)]` modules.

**Run unit tests:**
```bash
cargo test --lib
```

### Integration Tests
Located in `tests/integration/`.

**Run integration tests:**
```bash
cargo test --test '*'
```

## Test Infrastructure

### Test Helpers

The test suite includes helpers for:
- **TestBroker**: Embedded MQTT broker (uses mosquitto if available)
- **TestProxy**: Start/stop proxy instances
- **TestMqttClient**: Real MQTT client for testing

### Example Test

```rust
#[tokio::test]
async fn test_proxy_passthrough() -> Result<()> {
    // Start broker
    let broker = TestBroker::start().await;
    
    // Start proxy
    let proxy = TestProxy::start(broker.port()).await;
    
    // Connect client
    let mut client = TestMqttClient::connect("127.0.0.1", proxy.port(), "test").await?;
    
    // Test functionality
    client.publish("test/topic", "hello", QoS::AtMostOnce).await?;
    
    // Verify
    let received = client.wait_for_message(Duration::from_secs(2)).await?;
    assert_eq!(received.payload_str()?, "hello");
    
    Ok(())
}
```

## Prerequisites

### Required
- **Rust**: 1.70+
- **Cargo**: Latest stable

### Required for Integration Tests
- **mosquitto**: MQTT broker for testing
  ```bash
  # macOS
  brew install mosquitto
  
  # Ubuntu/Debian
  sudo apt-get install mosquitto
  ```

### Required for TLS Tests
- **openssl**: For certificate generation
  ```bash
  # macOS
  brew install openssl
  
  # Ubuntu/Debian
  sudo apt-get install openssl
  ```

**Note**: If mosquitto is not available, integration tests will attempt to use a mock broker (to be implemented).

## Test Categories

### 1. Unit Tests
- Config parsing
- Packet encoding/decoding
- Merkle tree generation
- Wasm verifier

### 2. Integration Tests
- Basic proxy passthrough
- Verification flow
- Sequencing flow
- Multiple clients
- QoS levels

### 3. End-to-End Tests (Future)
- Real broker tests
- Performance tests
- Stress tests

## Writing Tests

### Adding a New Integration Test

1. Create test file in `tests/integration/`
2. Import test helpers:
   ```rust
   #[path = "../common/mod.rs"]
   mod common;
   use common::*;
   ```
3. Use test helpers:
   ```rust
   #[tokio::test]
   async fn test_my_feature() -> Result<()> {
       let broker = TestBroker::start().await;
       let proxy = TestProxy::start(broker.port()).await;
       // ... test code
       Ok(())
   }
   ```

## Troubleshooting

### Tests Fail with "Connection Refused"
- Ensure mosquitto is installed and running
- Check that ports are available (tests use random ports)

### Tests Timeout
- Increase timeout in test
- Check that proxy/broker started correctly
- Verify network connectivity

### "Command not found: mosquitto"
- Install mosquitto (see Prerequisites)
- Or implement mock broker (TODO)

## CI Integration

Tests are designed to run in CI environments:
- No external dependencies required (uses mosquitto if available)
- Random port allocation (no conflicts)
- Automatic cleanup (Drop traits)

## Next Steps

- [ ] Add mock broker for tests without mosquitto
- [ ] Add performance benchmarks
- [ ] Add stress tests
- [ ] Add test coverage reporting
