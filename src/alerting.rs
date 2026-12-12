//! Webhook alerting for critical proxy events.
//!
//! Sends fire-and-forget HTTP/HTTPS POST requests to a configured webhook URL
//! using `reqwest` with strict timeouts, bounded concurrency, and rate limiting.

use crate::hooks::HookRunner;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;
use tracing::{debug, warn};

/// Maximum concurrent in-flight alert webhook requests.
const MAX_CONCURRENT_ALERTS: usize = 4;
/// Minimum interval (ms) between outbound webhook calls to prevent alert storms.
const ALERT_COOLDOWN_MS: u64 = 1_000;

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
    /// Remove CR/LF characters from all string fields to prevent log/header injection.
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
    client: reqwest::Client,
    url: String,
    hook_runner: Option<Arc<HookRunner>>,
    concurrency_sem: Arc<Semaphore>,
    last_sent_ms: Arc<AtomicU64>,
}

impl AlertSender {
    /// Parse an HTTP or HTTPS URL like `https://alerts.example.com/hook` into an AlertSender.
    /// Returns `None` if the URL scheme is unsupported or contains control characters.
    pub fn from_url(url: &str) -> Option<Self> {
        let trimmed = url.trim();
        if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
            return None;
        }
        if trimmed.bytes().any(|b| b < 0x20 || b == 0x7f) {
            return None;
        }
        let parsed = reqwest::Url::parse(trimmed).ok()?;
        parsed.host_str()?;

        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .ok()?;

        Some(Self {
            client,
            url: parsed.to_string(),
            hook_runner: None,
            concurrency_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_ALERTS)),
            last_sent_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Attach a hook runner for alert-triggered hooks.
    pub fn with_hook_runner(mut self, runner: Option<Arc<HookRunner>>) -> Self {
        self.hook_runner = runner;
        self
    }

    /// Fire-and-forget an alert. The HTTP(S) POST is rate-limited and bounded.
    pub fn send(&self, mut alert: Alert) {
        alert.sanitize();

        // Fire alert hooks (internally rate-limited & bounded)
        if let Some(ref hr) = self.hook_runner {
            hr.fire_alert(&alert);
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let prev = self.last_sent_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < ALERT_COOLDOWN_MS {
            debug!("Alert webhook throttled");
            return;
        }
        self.last_sent_ms.store(now_ms, Ordering::Relaxed);

        let permit = match self.concurrency_sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!("Alert webhook concurrency limit reached, dropping alert");
                return;
            }
        };

        let client = self.client.clone();
        let url = self.url.clone();
        let payload = serde_json::to_string(&alert).unwrap_or_default();

        tokio::spawn(async move {
            let _permit = permit;
            match client
                .post(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(payload)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    debug!(status = %resp.status(), "Alert webhook sent");
                }
                Ok(resp) => {
                    warn!(status = %resp.status(), "Alert webhook returned non-success status");
                }
                Err(e) => {
                    warn!(error = %e, "Alert webhook request failed");
                }
            }
        });
    }
}

/// Convenience: send an alert if the sender is configured.
pub fn send_alert(sender: &Option<Arc<AlertSender>>, alert: Alert) {
    if let Some(ref s) = sender {
        s.send(alert);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_url_accepts_http_and_https() {
        assert!(AlertSender::from_url("http://localhost:9000/alerts").is_some());
        assert!(AlertSender::from_url("https://alerts.example.com/hook").is_some());
    }

    #[test]
    fn test_from_url_rejects_invalid_and_crlf() {
        assert!(AlertSender::from_url("ftp://example.com/hook").is_none());
        assert!(AlertSender::from_url("http://example.com/a\r\nX-Injected: 1").is_none());
        assert!(AlertSender::from_url("not-a-url").is_none());
    }
}
