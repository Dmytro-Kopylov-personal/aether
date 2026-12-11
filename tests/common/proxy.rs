//! Proxy test helpers

use crate::common::utils::{find_available_port, wait_for_async, TEST_TIMEOUT};
use std::path::Path;
use std::process::{Child, Command};
use std::time::Duration;
use tokio::time::sleep;

pub struct TestProxy {
    proxy_port: u16,
    process: Option<Child>,
}

impl TestProxy {
    pub async fn start(backend_port: u16) -> Self {
        Self::start_with_backend("localhost", backend_port).await
    }

    pub async fn start_with_backend(backend_host: &str, backend_port: u16) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                backend_host,
                "--backend-port",
                &backend_port.to_string(),
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    pub fn port(&self) -> u16 {
        self.proxy_port
    }
    pub fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.proxy_port)
    }

    pub async fn start_no_stats(backend_port: u16) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--disable-stats",
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    pub async fn with_events_file(backend_port: u16, events_file: impl AsRef<Path>) -> Self {
        let proxy_port = find_available_port();
        let events_file = events_file.as_ref().to_string_lossy().to_string();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--enable-events",
                "--events-file",
                &events_file,
            ],
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn start_with_websocket(backend_port: u16, ws_port: Option<u16>) -> Self {
        let proxy_port = find_available_port();
        let proxy_port_s = proxy_port.to_string();
        let backend_port_s = backend_port.to_string();
        let ws_port_s = ws_port.map(|p| p.to_string());
        let mut cmd = Command::new(std::env!("CARGO_BIN_EXE_aether"));
        cmd.args([
            "--proxy-port",
            proxy_port_s.as_str(),
            "--backend-host",
            "localhost",
            "--backend-port",
            backend_port_s.as_str(),
            "--enable-events",
            "--events-websocket-enabled",
        ]);
        if let Some(ref ws_port_s) = ws_port_s {
            cmd.arg("--events-websocket-port");
            cmd.arg(ws_port_s);
        }
        let process = cmd.spawn().ok();
        assert!(process.is_some(), "Failed to start proxy process");
        let ready = wait_for_async(
            || async {
                tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
                    .await
                    .is_ok()
            },
            Duration::from_secs(30),
        )
        .await;
        assert!(
            ready,
            "Proxy failed to start on port {} within timeout",
            proxy_port
        );
        sleep(Duration::from_millis(500)).await;
        Self {
            proxy_port,
            process,
        }
    }

    pub async fn with_tls(
        backend_port: u16,
        server_cert_path: &Path,
        server_key_path: &Path,
    ) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--tls-enabled",
                "--tls-cert",
                server_cert_path.to_str().unwrap(),
                "--tls-key",
                server_key_path.to_str().unwrap(),
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    pub async fn with_tls_and_client_auth(
        backend_port: u16,
        server_cert_path: &Path,
        server_key_path: &Path,
        ca_cert_path: &Path,
    ) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--tls-enabled",
                "--tls-cert",
                server_cert_path.to_str().unwrap(),
                "--tls-key",
                server_key_path.to_str().unwrap(),
                "--tls-ca",
                ca_cert_path.to_str().unwrap(),
                "--tls-client-verification",
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    pub async fn with_upstream_tls(backend_port: u16, ca_cert_path: &Path) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--backend-tls-enabled",
                "--backend-tls-ca",
                ca_cert_path.to_str().unwrap(),
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    pub async fn with_full_tls(
        backend_port: u16,
        server_cert_path: &Path,
        server_key_path: &Path,
        ca_cert_path: &Path,
    ) -> Self {
        let proxy_port = find_available_port();
        Self::spawn_with_timeout(
            &[
                "--proxy-port",
                &proxy_port.to_string(),
                "--backend-host",
                "localhost",
                "--backend-port",
                &backend_port.to_string(),
                "--tls-enabled",
                "--tls-cert",
                server_cert_path.to_str().unwrap(),
                "--tls-key",
                server_key_path.to_str().unwrap(),
                "--backend-tls-enabled",
                "--backend-tls-ca",
                ca_cert_path.to_str().unwrap(),
            ],
            TEST_TIMEOUT,
        )
        .await
    }

    async fn spawn_with_timeout(args: &[&str], timeout: Duration) -> Self {
        let proxy_port = args
            .windows(2)
            .find(|pair| pair[0] == "--proxy-port")
            .and_then(|pair| pair[1].parse::<u16>().ok())
            .expect("--proxy-port must be provided");
        let process = Command::new(std::env!("CARGO_BIN_EXE_aether"))
            .args(args)
            .spawn()
            .ok();
        assert!(process.is_some(), "Failed to start proxy process");
        let ready = wait_for_async(
            || async {
                tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
                    .await
                    .is_ok()
            },
            timeout,
        )
        .await;
        assert!(
            ready,
            "Proxy failed to start on port {} within timeout",
            proxy_port
        );
        sleep(Duration::from_millis(200)).await;
        Self {
            proxy_port,
            process,
        }
    }
}

impl Drop for TestProxy {
    fn drop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}
