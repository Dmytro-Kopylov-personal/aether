//! Webhook alerting for critical proxy events.
//!
//! Sends fire-and-forget HTTP POST requests to a configured webhook URL.
//! Non-blocking — alerts are sent on a spawned task so the hot path is never delayed.
//!
//! Supports HTTP URLs only (https:// can be proxied via local sidecar if needed).
//! DNS hostnames and IPv6 addresses are supported.

use crate::hooks::HookRunner;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::{debug, warn};

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "alert", content = "details")]
#[allow(dead_code)]
pub enum Alert {
    #[serde(rename = "broker_disconnected")]
    BrokerDisconnected {
        error: String,
        retry_count: u32,
        backoff_ms: u64,
    },
    #[serde(rename = "broker_reconnect_failed")]
    BrokerReconnectFailed {
        error: String,
        retries_exhausted: bool,
    },
    #[serde(rename = "tls_error")]
    TlsError { peer: String, error: String },
}

impl Alert {
    /// Remove CR/LF characters from all string fields to prevent HTTP header injection.
    fn sanitize(&mut self) {
        match self {
            Alert::BrokerDisconnected { error, .. } => sanitize_str(error),
            Alert::BrokerReconnectFailed { error, .. } => sanitize_str(error),
            Alert::TlsError { peer, error } => {
                sanitize_str(peer);
                sanitize_str(error);
            }
        }
    }
}

fn sanitize_str(s: &mut String) {
    if s.contains('\r') || s.contains('\n') {
        *s = s.replace('\r', "").replace('\n', " ");
    }
}

#[derive(Clone)]
pub struct AlertSender {
    host: String,
    port: u16,
    path: String,
    hook_runner: Option<Arc<HookRunner>>,
}

impl AlertSender {
    /// Parse an HTTP URL like `http://localhost:9000/alerts` into an AlertSender.
    /// Returns `None` if the URL is not HTTP or malformed.
    /// Supports `http://host:port/path`, `http://host/path`, and `http://[ipv6]:port/path`.
    pub fn from_url(url: &str) -> Option<Self> {
        let without_proto = url.strip_prefix("http://")?;
        let (host_port, path) = without_proto.split_once('/').unwrap_or((without_proto, ""));

        let (host, port) = if let Some(rest) = host_port.strip_prefix('[') {
            // IPv6 bracket notation: [::1]:8080
            let (ipv6, port_str) = rest.split_once("]:")?;
            let p = port_str.parse::<u16>().ok()?;
            (ipv6.to_string(), p)
        } else if let Some((h, p)) = host_port.rsplit_once(':') {
            // IPv4 or hostname with port
            (h.to_string(), p.parse::<u16>().ok()?)
        } else {
            (host_port.to_string(), 80)
        };

        Some(Self {
            host,
            port,
            path: format!("/{}", path),
            hook_runner: None,
        })
    }

    /// Attach a hook runner for alert-triggered hooks.
    pub fn with_hook_runner(mut self, runner: Option<Arc<HookRunner>>) -> Self {
        self.hook_runner = runner;
        self
    }

    /// Fire-and-forget an alert. The HTTP POST is sent on a spawned task.
    pub fn send(&self, mut alert: Alert) {
        alert.sanitize();

        // Fire alert hooks
        if let Some(ref hr) = self.hook_runner {
            hr.fire_alert(&alert);
        }

        let host = self.host.clone();
        let port = self.port;
        let path = self.path.clone();
        let payload = serde_json::to_string(&alert).unwrap_or_default();

        tokio::spawn(async move {
            let addr_str = format!("{}:{}", host, port);
            let addr = match tokio::net::lookup_host(&addr_str).await {
                Ok(mut addrs) => match addrs.next() {
                    Some(a) => a,
                    None => {
                        warn!(target = %addr_str, "Alert webhook DNS resolution returned no addresses");
                        return;
                    }
                },
                Err(e) => {
                    warn!(error = %e, target = %addr_str, "Failed to resolve alert webhook address");
                    return;
                }
            };

            let stream = match tokio::time::timeout(
                Duration::from_secs(5),
                TcpStream::connect(addr),
            )
            .await
            {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    warn!(error = %e, %addr, "Alert webhook connection failed");
                    return;
                }
                Err(_) => {
                    warn!(%addr, "Alert webhook connection timed out");
                    return;
                }
            };

            let body = format!(
                "POST {} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                path, host, port, payload.len(), payload
            );

            let mut stream = stream;
            if let Err(e) =
                tokio::time::timeout(Duration::from_secs(5), stream.write_all(body.as_bytes()))
                    .await
            {
                warn!(error = %e, "Alert webhook write failed");
                return;
            }
            let _ = stream.shutdown().await;
            debug!("Alert webhook sent");
        });
    }
}

/// Convenience: send an alert if the sender is configured.
pub fn send_alert(sender: &Option<Arc<AlertSender>>, alert: Alert) {
    if let Some(ref s) = sender {
        s.send(alert);
    }
}
