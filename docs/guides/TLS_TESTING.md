# TLS Configuration & Testing

Aether uses `rustls` 0.23 (with the `aws-lc-rs` crypto provider and `rustls-pki-types` for PEM parsing) — pure Rust TLS with no OpenSSL runtime dependency.

![Aether TLS Deployment Modes](../diagrams/tls-modes.svg)

---

## TLS Modes & CLI Flags

### 1. TLS Termination (Client TLS → Plain Broker)

```bash
aether \
  --tls-enabled \
  --tls-cert server.crt \
  --tls-key server.key
```

### 2. Upstream TLS (Plain Client → TLS Broker)

```bash
aether \
  --backend-host mqtt.example.com \
  --backend-port 8883 \
  --backend-tls-enabled \
  --backend-tls-ca ca.crt
```

When `--backend-tls-ca` is omitted, Aether verifies the broker certificate against Mozilla's root store (`webpki-roots`). For local self-signed brokers during testing, `--backend-tls-insecure` skips certificate verification (never use in production).

### 3. End-to-End TLS (Client TLS → TLS Broker)

```bash
aether \
  --tls-enabled --tls-cert server.crt --tls-key server.key \
  --backend-host mqtt.example.com --backend-port 8883 \
  --backend-tls-enabled --backend-tls-ca broker-ca.crt
```

### 4. Mutual TLS (Client Certificate Authentication)

```bash
aether \
  --tls-enabled \
  --tls-cert server.crt \
  --tls-key server.key \
  --tls-ca ca.crt \
  --tls-client-verification
```

Clients must present a valid X.509 certificate signed by `ca.crt` with the `clientAuth` Extended Key Usage.

---

## Generating Test Certificates

### Self-Signed Server Certificate

```bash
openssl genrsa -out server.key 2048
openssl req -new -x509 -key server.key -out server.crt -days 365 \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

### CA + Server + Client Certificates (for mTLS)

```bash
# CA
openssl genrsa -out ca.key 2048
openssl req -new -x509 -key ca.key -out ca.crt -days 3650 -subj "/CN=AetherTestCA"

# Server certificate
openssl genrsa -out server.key 2048
openssl req -new -key server.key -out server.csr -subj "/CN=localhost"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 365 \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth")

# Client certificate (includes clientAuth EKU required by rustls)
openssl genrsa -out client.key 2048
openssl req -new -key client.key -out client.csr -subj "/CN=test-client"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 365 \
  -extfile <(printf "extendedKeyUsage=clientAuth")
```

### Production Certificates

Use certificates issued by a trusted CA (for example Let's Encrypt):

```bash
aether --tls-enabled \
  --tls-cert /etc/letsencrypt/live/mqtt.example.com/fullchain.pem \
  --tls-key /etc/letsencrypt/live/mqtt.example.com/privkey.pem
```

---

## Running the TLS Test Suite

Prerequisites: `mosquitto` and `openssl` on `PATH`.

```bash
cargo test --test proxy_tls_test
```

The suite in [tests/integration/proxy_tls_test.rs](../../tests/integration/proxy_tls_test.rs) generates ephemeral CA, server, and client certificates in a temporary directory (`TlsTestCerts` / `TlsTestConfig` in `tests/common/tls.rs`) and tests:

| Test | Coverage |
|------|----------|
| `test_tls_termination` | Client TLS → proxy termination → plain broker |
| `test_upstream_tls` | Plain client → proxy → TLS broker |
| `test_full_tls` | Client TLS → proxy → TLS broker |
| `test_tls_with_client_cert` | Mutual TLS client certificate verification |
| `test_tls_handshake_failure` | Untrusted / invalid client certificate rejection |

*(Note: On Ubuntu with AppArmor enabled for `mosquitto`, the default AppArmor profile blocks `mosquitto` from reading temporary TLS config files under `/tmp`. CI unloads the profile before running `cargo test`.)*

---

## Related Documentation

- [CLI Flags Reference](../user/CLI_FLAGS.md#tls)
- [Security Architecture](../SECURITY_REVIEW.md)
- [Architecture](../developer/ARCHITECTURE.md)
