# TLS Testing Strategy

## Overview

TLS support is fully implemented: client TLS (termination), upstream TLS to the broker, end-to-end TLS, and client certificate verification. This document covers the test strategy and certificate generation.

## Generating TLS Certificates

To use TLS with Aether, you need a certificate and private key. Here's how to generate a self-signed certificate for testing:

### Quick Self-Signed Certificate (macOS / Linux)

```bash
# Generate private key
openssl genrsa -out server.key 2048

# Generate self-signed certificate (valid 365 days)
openssl req -new -x509 -key server.key -out server.crt -days 365 \
  -subj "/C=US/ST=CA/L=SF/O=Aether/CN=localhost"

# Start Aether with TLS
aether --tls-enabled --tls-cert server.crt --tls-key server.key
```

### Client Certificate Authentication

```bash
# Generate CA key and cert
openssl genrsa -out ca.key 2048
openssl req -new -x509 -key ca.key -out ca.crt -days 3650 \
  -subj "/C=US/ST=CA/L=SF/O=AetherCA/CN=AetherCA"

# Generate client key and CSR
openssl genrsa -out client.key 2048
openssl req -new -key client.key -out client.csr \
  -subj "/C=US/ST=CA/L=SF/O=Client/CN=client"

# Sign client cert with CA
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key \
  -CAcreateserial -out client.crt -days 365

# Start Aether requiring client certs
aether --tls-enabled --tls-cert server.crt --tls-key server.key \
       --tls-ca ca.crt --tls-client-verification
```

### Production Certificates

For production, use certificates from a trusted CA (e.g., Let's Encrypt):
```bash
certbot certonly --standalone -d your-domain.com
aether --tls-enabled \
  --tls-cert /etc/letsencrypt/live/your-domain.com/fullchain.pem \
  --tls-key /etc/letsencrypt/live/your-domain.com/privkey.pem
```

## Current Status

- ✅ **TLS test infrastructure created**: Certificate generation, test helpers
- ✅ **TLS implementation**: Fully implemented in proxy
  - TLS termination (client TLS → proxy → broker plain)
  - Upstream TLS (client plain → proxy → broker TLS)
  - Full TLS (client TLS → proxy → broker TLS)
- ✅ **TLS client support**: Implemented in test client (`TestMqttClient::connect_tls`)
- ✅ **TLS tests**: Most tests passing
  - `test_tls_termination`: ✅ PASSING
  - `test_upstream_tls`: ✅ PASSING
  - `test_full_tls`: ✅ PASSING (when run individually)
  - `test_tls_handshake_failure`: ✅ PASSING
  - `test_tls_with_client_cert`: ✅ PASSING (re-enabled with the rustls 0.23 upgrade)

## Test Infrastructure

### Certificate Generation

The test suite includes `TlsTestCerts` which automatically generates test certificates:

```rust
let tls_config = TlsTestConfig::without_client_verification()?;
// Provides:
// - CA certificate
// - Server certificate and key
// - Client certificate and key
```

**Requirements:**
- `openssl` must be installed
- Certificates are generated in a temporary directory
- Automatically cleaned up when test completes

### Test Helpers

**TlsTestCerts:**
- Generates CA, server, and client certificates
- Uses openssl command-line tools
- Returns error if openssl is not available

**TlsTestConfig:**
- Wraps `TlsTestCerts` with configuration
- `with_client_verification()`: Enable client cert verification
- `without_client_verification()`: Disable client cert verification

## Test Scenarios

### 1. TLS Termination

**Test**: `test_tls_termination`

**Scenario:**
- Client connects to proxy with TLS
- Proxy terminates TLS and forwards plain MQTT to broker
- Broker receives plain MQTT

**Flow:**
```
Client (TLS) → Proxy (TLS termination) → Broker (plain MQTT)
```

### 2. TLS with Client Certificate

**Test**: `test_tls_with_client_cert`

**Scenario:**
- Client connects with TLS and client certificate
- Proxy verifies client certificate
- Connection succeeds if certificate is valid

### 3. TLS Handshake Failure

**Test**: `test_tls_handshake_failure`

**Scenario:**
- Client connects with invalid certificate
- Proxy rejects connection
- Connection fails

### 4. Upstream TLS

**Test**: `test_upstream_tls`

**Scenario:**
- Client connects to proxy with plain MQTT
- Proxy connects to broker with TLS
- Broker receives TLS-encrypted MQTT

**Flow:**
```
Client (plain) → Proxy → Broker (TLS)
```

### 5. Full TLS

**Test**: `test_full_tls`

**Scenario:**
- Client connects to proxy with TLS
- Proxy connects to broker with TLS
- End-to-end TLS encryption

**Flow:**
```
Client (TLS) → Proxy → Broker (TLS)
```

## Implementation Plan

### Phase 1: Test Infrastructure ✅

- [x] Certificate generation (`TlsTestCerts`, `TlsTestConfig`)
- [x] Test helpers
- [x] Test placeholders

### Phase 2: TLS Implementation ✅

- [x] Add TLS dependencies (`tokio-rustls`, `rustls`, `rustls-pemfile`)
- [x] Implement TLS server in proxy (`src/proxy/tls.rs`, `src/proxy/server.rs`)
- [x] Implement TLS client in proxy (upstream) (`src/proxy/forwarder.rs`)
- [x] Add TLS configuration to Config (`src/config.rs`)
- [x] Update ConnectionHandler for TLS (`src/proxy/connection.rs`)

### Phase 3: Test Implementation ✅

- [x] Implement `TestProxy::with_tls()`
- [x] Implement `TestProxy::with_tls_and_client_auth()`
- [x] Implement `TestProxy::with_upstream_tls()`
- [x] Implement `TestProxy::with_full_tls()`
- [x] Implement `TestMqttClient::connect_tls()`
- [x] Implement `TestMqttClient::connect_tls_with_client_cert()`
- [x] Implement `TestBroker::start_with_tls()`
- [x] Enable TLS tests (most tests enabled and passing)

### Phase 4: Client Certificate Test ✅

- [x] Re-enable `test_tls_with_client_cert` with the rustls 0.23 upgrade

## Running TLS Tests

### Running All TLS Tests

```bash
# Run all TLS tests (most are enabled and passing)
cargo test --test proxy_tls_test

# Run with output
cargo test --test proxy_tls_test -- --nocapture

# Run ignored tests (if any)
cargo test --test proxy_tls_test -- --ignored
```

### Test Status

- ✅ `test_tls_termination` - PASSING
- ✅ `test_upstream_tls` - PASSING
- ✅ `test_full_tls` - PASSING (when run individually; may have port conflicts when all tests run together)
- ✅ `test_tls_handshake_failure` - PASSING
- ✅ `test_tls_with_client_cert` - PASSING

## Prerequisites

### Required for TLS Tests

1. **openssl**: For certificate generation
   ```bash
   # macOS
   brew install openssl
   
   # Ubuntu/Debian
   sudo apt-get install openssl
   ```

2. **TLS Dependencies**:
   - `tokio-rustls`
   - `rustls`
   - `rustls-pemfile`

## Test Certificate Details

### Generated Certificates

- **CA Certificate**: Self-signed, valid for 365 days
- **Server Certificate**: Signed by CA, CN=localhost
- **Client Certificate**: Signed by CA, CN=test-client
- **Key Size**: 2048 bits (RSA)

### Certificate Locations

Certificates are generated in a temporary directory:
- Automatically cleaned up after test
- Unique per test run
- Not committed to repository

## Security Considerations

### Test Certificates

- **Purpose**: Testing only, not for production
- **Validity**: 365 days
- **Security**: Self-signed, no real CA
- **Storage**: Temporary, auto-deleted

### Production TLS

When implementing production TLS:
- Use real CA-signed certificates
- Support certificate rotation
- Implement proper certificate validation
- Support certificate pinning

## Example Test (Current Implementation)

```rust
#[tokio::test]
async fn test_tls_termination() -> Result<()> {
    // Generate test certificates
    let tls_config = TlsTestConfig::without_client_verification()?;
    
    // Store paths to keep them alive
    let server_cert = tls_config.certs.server_cert_path().to_path_buf();
    let server_key = tls_config.certs.server_key_path().to_path_buf();
    let ca_cert = tls_config.certs.ca_cert_path().to_path_buf();
    
    // Start broker (plain MQTT)
    let broker = TestBroker::start().await;
    
    // Start proxy with TLS termination
    let proxy = TestProxy::with_tls(
        broker.port(),
        &server_cert,
        &server_key,
    ).await;
    
    // Connect client with TLS
    let mut client = TestMqttClient::connect_tls(
        "localhost",
        proxy.port(),
        "tls_client",
        &ca_cert,
    ).await?;
    
    // Test passthrough
    client.subscribe("test/topic", rumqttc::QoS::AtMostOnce).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    client.publish("test/topic", "tls message", rumqttc::QoS::AtMostOnce).await?;
    
    let received = client.wait_for_message(Duration::from_secs(2)).await?;
    assert_eq!(received.payload_str()?, "tls message");
    
    Ok(())
}
```

**See `tests/integration/proxy_tls_test.rs` for all implemented TLS tests.**

## Next Steps

All TLS phases are complete. The remaining operational note: `test_full_tls`
can hit port contention with mosquitto when the full suite runs together and
is reliable when run individually.

## References

- [Design Whitepaper](../developer/MQTT_DEBUG_PROXY_WHITEPAPER.md)
- [TLS tests](../../tests/integration/proxy_tls_test.rs)
