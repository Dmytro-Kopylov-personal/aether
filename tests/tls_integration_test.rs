//! TLS integration tests for the proxy

use aether::proxy::tls;

#[path = "common/mod.rs"]
mod common;

use common::TlsTestCerts;

#[tokio::test]
async fn test_tls_server_config_loading() {
    common::install_crypto_provider();
    // Generate test certificates
    let certs = TlsTestCerts::generate().expect("Failed to create test certificates");

    // Test that TLS server config can be loaded
    let server_config = tls::load_tls_server_config(
        certs.server_cert_path(),
        certs.server_key_path(),
        false, // No client verification
        None,
    );

    assert!(
        server_config.is_ok(),
        "TLS server config should load successfully"
    );
}

#[tokio::test]
async fn test_tls_client_config_loading() {
    common::install_crypto_provider();
    // Generate test certificates
    let certs = TlsTestCerts::generate().expect("Failed to create test certificates");

    // Test that TLS client config can be loaded
    let client_config = tls::load_tls_client_config(
        Some(certs.ca_cert_path()),
        false, // Not insecure
    );

    assert!(
        client_config.is_ok(),
        "TLS client config should load successfully"
    );
}

#[tokio::test]
async fn test_tls_with_client_verification() {
    common::install_crypto_provider();
    // Generate test certificates including client cert
    let certs = TlsTestCerts::generate().expect("Failed to create test certificates");

    // Test that server config with client verification can be loaded
    let server_config = tls::load_tls_server_config(
        certs.server_cert_path(),
        certs.server_key_path(),
        true, // Client verification enabled
        Some(certs.ca_cert_path()),
    );

    assert!(
        server_config.is_ok(),
        "TLS server config with client verification should load"
    );
}

#[tokio::test]
async fn test_tls_insecure_mode() {
    common::install_crypto_provider();
    // Test that TLS client config with insecure mode can be loaded
    let client_config = tls::load_tls_client_config(
        None, // No CA path
        true, // Insecure mode
    );

    assert!(
        client_config.is_ok(),
        "TLS client config with insecure mode should load"
    );
}
