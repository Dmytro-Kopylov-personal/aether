//! Common test utilities and helpers for Aether tests
// Each integration test binary uses a different subset of these re-exports.
#![allow(unused)]

pub mod broker;
pub mod client;
pub mod proxy;
pub mod tls;
pub mod utils;

pub use broker::TestBroker;
pub use client::{TestMqtt5Client, TestMqttClient};
pub use proxy::TestProxy;
pub use tls::{TlsTestCerts, TlsTestConfig};
pub use utils::*;

/// rustls 0.23 has no automatic process-level crypto provider when both the
/// aws-lc-rs and ring features are enabled; install one explicitly.
pub fn install_crypto_provider() {
    static INIT: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    INIT.get_or_init(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("install default crypto provider");
    });
}
