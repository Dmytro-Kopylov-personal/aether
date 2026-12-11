//! Embedded MQTT broker for testing
// Compiled into every integration test binary; not all use every helper.
#![allow(unused)]

use crate::common::utils::{find_available_port, wait_for_async, TEST_TIMEOUT};
use std::process::{Child, Command};
use std::time::Duration;
use tokio::time::sleep;

/// A test MQTT broker that runs a local mosquitto instance
///
/// This starts a local mosquitto broker process on localhost (127.0.0.1)
/// for integration testing. The broker is automatically cleaned up when
/// the TestBroker is dropped.
pub struct TestBroker {
    port: u16,
    process: Option<Child>,
    use_mosquitto: bool,
}

impl TestBroker {
    /// Start a local mosquitto broker instance on a specific port
    ///
    /// This starts a local mosquitto process on localhost (127.0.0.1) bound to
    /// the given port. Useful when you need the broker to restart on the same
    /// port (e.g. reconnection tests).
    pub async fn start_on_port(port: u16) -> Self {
        if Self::mosquitto_available() {
            Self::start_mosquitto(port).await
        } else {
            Self::start_mock(port).await
        }
    }

    /// Start a local mosquitto broker instance on an available port
    ///
    /// This starts a local mosquitto process on localhost (127.0.0.1)
    /// and waits for it to be ready before returning.
    pub async fn start() -> Self {
        let port = find_available_port();

        // Use local mosquitto instance for integration tests
        if Self::mosquitto_available() {
            Self::start_mosquitto(port).await
        } else {
            // Fall back to mock broker (to be implemented)
            Self::start_mock(port).await
        }
    }

    /// Start a local mosquitto broker instance for testing
    ///
    /// This starts mosquitto on localhost (127.0.0.1) with the specified port.
    /// The broker runs as a separate process and is automatically cleaned up
    /// when the TestBroker is dropped.
    async fn start_mosquitto(port: u16) -> Self {
        // Start local mosquitto instance on localhost (127.0.0.1)
        // -p: specify port
        // -v: verbose logging (helpful for debugging)
        // Note: By default mosquitto binds to all interfaces, but for tests
        // we want it on localhost only. The connection check ensures it's on 127.0.0.1
        let process = Command::new("mosquitto")
            .args([
                "-p",
                &port.to_string(),
                "-v", // Verbose logging for test debugging
            ])
            .spawn()
            .ok();

        if process.is_none() {
            panic!("Failed to start local mosquitto broker. Make sure mosquitto is installed and available in PATH.");
        }

        // Wait for broker to be ready by trying to connect
        // This ensures the broker is actually listening on localhost before we return
        Self::wait_for_broker(port).await;

        Self {
            port,
            process,
            use_mosquitto: true,
        }
    }

    /// Wait for broker to be ready by attempting to connect
    async fn wait_for_broker(port: u16) {
        use crate::common::utils::wait_for_async;

        // Wait up to 5 seconds for broker to be ready
        let ready = wait_for_async(
            || async {
                tokio::net::TcpStream::connect(format!("127.0.0.1:{}", port))
                    .await
                    .is_ok()
            },
            Duration::from_secs(5),
        )
        .await;

        if !ready {
            panic!("Broker failed to start on port {} within timeout", port);
        }

        // Give it a bit more time to fully initialize
        sleep(Duration::from_millis(200)).await;
    }

    /// Start mock broker (simple TCP server that responds to MQTT)
    async fn start_mock(_port: u16) -> Self {
        // TODO: Implement simple mock broker
        // For now, assume mosquitto is available
        panic!("Mock broker not yet implemented. Please install mosquitto.");
    }

    /// Check if local mosquitto is available in PATH
    ///
    /// This verifies that mosquitto can be found and executed locally.
    fn mosquitto_available() -> bool {
        Command::new("mosquitto").arg("--version").output().is_ok()
    }

    /// Get the broker port
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Get the broker address
    pub fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Start broker with TLS
    pub async fn start_with_tls(
        server_cert_path: &std::path::Path,
        server_key_path: &std::path::Path,
    ) -> Self {
        let port = find_available_port();

        // Start mosquitto with TLS configuration
        // mosquitto requires a config file for TLS
        use std::io::Write;
        use tempfile::NamedTempFile;

        // Get CA cert path (should be in same directory as server cert)
        let ca_cert_path = server_cert_path.parent().unwrap().join("ca.crt");

        // Create temporary mosquitto config file.
        // IMPORTANT: Do NOT add `bind_address` here. In mosquitto 2.x that directive
        // creates an *extra* default listener on port 1883 in addition to the explicit
        // `listener <port>` below.  When multiple TLS tests run concurrently, every
        // instance would attempt to bind 1883 and all but the first would fail with
        // "Address already in use".  The `listener <port>` line is sufficient.
        let mut config_file = NamedTempFile::new().expect("Failed to create temp config file");
        writeln!(config_file, "listener {}", port).unwrap();
        writeln!(config_file, "cafile {}", ca_cert_path.display()).unwrap();
        writeln!(config_file, "certfile {}", server_cert_path.display()).unwrap();
        writeln!(config_file, "keyfile {}", server_key_path.display()).unwrap();
        writeln!(config_file, "require_certificate false").unwrap();
        writeln!(config_file, "allow_anonymous true").unwrap();
        config_file.flush().unwrap();

        let config_path = config_file.path();

        let process = Command::new("mosquitto")
            .args([
                "-c",
                config_path.to_str().unwrap(),
                "-v", // Verbose logging
            ])
            .spawn()
            .ok();

        if process.is_none() {
            panic!("Failed to start mosquitto with TLS. Make sure mosquitto is installed.");
        }

        // Keep config_file alive by storing it (it will be cleaned up when TestBroker is dropped)
        // For now, we'll just wait - the file will persist until process ends
        // Wait for broker to be ready
        Self::wait_for_broker(port).await;

        Self {
            port,
            process,
            use_mosquitto: true,
        }
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}
