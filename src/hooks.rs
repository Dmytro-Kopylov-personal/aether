//! External command hooks — run user-defined commands on session and alert events.
//!
//! Hooks are defined in the config file and executed asynchronously.
//! Event context is passed via environment variables.

use crate::alerting::Alert;
use crate::session::Session;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tracing::{info, warn};

/// Maximum concurrent hook child processes to prevent fork-bomb DoS.
const MAX_CONCURRENT_HOOKS: usize = 8;
/// Minimum interval (ms) between consecutive `alert` hook bursts.
const ALERT_HOOK_COOLDOWN_MS: u64 = 1_000;
/// Maximum bytes of hook stdout/stderr logged.
const MAX_HOOK_LOG_BYTES: usize = 4096;

// ── Config ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HookConfig {
    /// Human-readable name for logging.
    pub name: String,
    /// Trigger event: "session_start", "session_stop", "alert", "export", "topic_publish".
    pub trigger: String,
    /// Shell command to execute (path or command name). Searched via PATH.
    pub command: String,
    /// Arguments passed to the command.
    #[serde(default)]
    pub args: Vec<String>,
    /// Timeout in seconds for the command. Default 30.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// Optional topic filter (only for "topic_publish" trigger).
    #[serde(default)]
    pub topic_filter: Option<String>,
}

fn default_timeout_secs() -> u64 {
    30
}

/// Valid trigger names for validation.
const VALID_TRIGGERS: &[&str] = &[
    "session_start",
    "session_stop",
    "alert",
    "export",
    "topic_publish",
];

impl HookConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("Hook name must not be empty".into());
        }
        if self.command.trim().is_empty() {
            return Err(format!("Hook '{}': command must not be empty", self.name));
        }
        if !VALID_TRIGGERS.contains(&self.trigger.as_str()) {
            return Err(format!(
                "Hook '{}': unknown trigger '{}'. Valid: {}",
                self.name,
                self.trigger,
                VALID_TRIGGERS.join(", ")
            ));
        }
        Ok(())
    }
}

// ── Runner ─────────────────────────────────────────────────────────────────────

pub struct HookRunner {
    hooks: Vec<HookConfig>,
    concurrency_sem: Arc<Semaphore>,
    last_alert_ms: Arc<AtomicU64>,
}

impl HookRunner {
    pub fn new(hooks: Vec<HookConfig>) -> Result<Self, String> {
        for hook in &hooks {
            hook.validate()?;
        }
        info!(count = hooks.len(), "Hook runner initialised");
        Ok(Self {
            hooks,
            concurrency_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_HOOKS)),
            last_alert_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Execute all hooks matching the given trigger.
    /// Fire-and-forget: spawns each hook command in a bounded background task.
    pub fn fire(&self, trigger: &str, context: HashMap<String, String>) {
        if trigger == "alert" {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let prev = self.last_alert_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(prev) < ALERT_HOOK_COOLDOWN_MS {
                warn!("Alert hook rate-limited to prevent process flood");
                return;
            }
            self.last_alert_ms.store(now_ms, Ordering::Relaxed);
        }

        let trigger_owned = trigger.to_string();
        for hook in &self.hooks {
            if hook.trigger != trigger_owned {
                continue;
            }
            // For topic_publish, check topic filter
            if trigger_owned == "topic_publish" {
                if let Some(ref filter) = hook.topic_filter {
                    let topic = context.get("topic").map(|s| s.as_str()).unwrap_or("");
                    if !topic_matches_hook(filter, topic) {
                        continue;
                    }
                }
            }
            let permit = match self.concurrency_sem.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    warn!(
                        hook = %hook.name,
                        trigger = %trigger_owned,
                        max = MAX_CONCURRENT_HOOKS,
                        "Hook concurrency limit reached, skipping execution"
                    );
                    continue;
                }
            };
            let cmd = hook.command.clone();
            let args = hook.args.clone();
            let timeout = Duration::from_secs(hook.timeout_secs);
            let hook_name = hook.name.clone();
            let ctx = context.clone();
            let tri = trigger_owned.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let result = tokio::time::timeout(timeout, async {
                    let mut child = Command::new(&cmd);
                    child.args(&args);
                    // Pass context via env vars
                    child.env("AETHER_HOOK_EVENT", &tri);
                    for (k, v) in &ctx {
                        child.env(format!("AETHER_{}", k.to_uppercase()), v);
                    }
                    child.kill_on_drop(true);
                    match child.output().await {
                        Ok(output) => {
                            if output.status.success() {
                                info!(
                                    hook = %hook_name,
                                    trigger = %tri,
                                    "Hook succeeded"
                                );
                                if !output.stdout.is_empty() {
                                    let slice = &output.stdout
                                        [..output.stdout.len().min(MAX_HOOK_LOG_BYTES)];
                                    info!(
                                        hook = %hook_name,
                                        stdout = %String::from_utf8_lossy(slice).trim(),
                                        "Hook stdout"
                                    );
                                }
                                Ok(())
                            } else {
                                let slice =
                                    &output.stderr[..output.stderr.len().min(MAX_HOOK_LOG_BYTES)];
                                let stderr = String::from_utf8_lossy(slice);
                                warn!(
                                    hook = %hook_name,
                                    trigger = %tri,
                                    code = ?output.status.code(),
                                    stderr = %stderr.trim(),
                                    "Hook failed"
                                );
                                Err(())
                            }
                        }
                        Err(e) => {
                            warn!(
                                hook = %hook_name,
                                trigger = %tri,
                                error = %e,
                                "Hook execution error"
                            );
                            Err(())
                        }
                    }
                })
                .await;
                if result.is_err() {
                    warn!(
                        hook = %hook_name,
                        trigger = %tri,
                        timeout_secs = timeout.as_secs(),
                        "Hook timed out"
                    );
                }
            });
        }
    }
}

/// Simple MQTT wildcard match for hook topic filters.
fn topic_matches_hook(pattern: &str, topic: &str) -> bool {
    let pat_segments: Vec<&str> = pattern.split('/').collect();
    let topic_segments: Vec<&str> = topic.split('/').collect();
    for (i, pat) in pat_segments.iter().enumerate() {
        if *pat == "#" {
            return true;
        }
        if *pat == "+" {
            if i >= topic_segments.len() {
                return false;
            }
            continue;
        }
        if i >= topic_segments.len() || *pat != topic_segments[i] {
            return false;
        }
    }
    pat_segments.len() == topic_segments.len()
}

// ── Convenience helpers ────────────────────────────────────────────────────────

impl HookRunner {
    /// Fire session_start hooks.
    pub fn fire_session_start(&self, session: &Session) {
        let mut ctx = HashMap::new();
        ctx.insert("session_id".into(), session.id.to_string());
        ctx.insert("session_name".into(), session.name.clone());
        if let Some(ref desc) = session.description {
            ctx.insert("session_description".into(), desc.clone());
        }
        self.fire("session_start", ctx);
    }

    /// Fire session_stop hooks.
    pub fn fire_session_stop(&self, session: &Session) {
        let mut ctx = HashMap::new();
        ctx.insert("session_id".into(), session.id.to_string());
        ctx.insert("session_name".into(), session.name.clone());
        if let Some(ref desc) = session.description {
            ctx.insert("session_description".into(), desc.clone());
        }
        self.fire("session_stop", ctx);
    }

    /// Fire alert hooks.
    pub fn fire_alert(&self, alert: &Alert) {
        let mut ctx = HashMap::new();
        let (alert_type, details) = alert.as_fields();
        ctx.insert("alert_type".into(), alert_type.into());
        ctx.insert("alert_details".into(), details);
        self.fire("alert", ctx);
    }

    /// Fire export hooks.
    pub fn fire_export(&self, session_id: i64, session_name: &str, format: &str) {
        let mut ctx = HashMap::new();
        ctx.insert("session_id".into(), session_id.to_string());
        ctx.insert("session_name".into(), session_name.into());
        ctx.insert("format".into(), format.into());
        self.fire("export", ctx);
    }

    /// Fire topic_publish hooks.
    // Documented hook trigger (README); wiring into the publish path is pending.
    #[allow(dead_code)]
    pub fn fire_topic_publish(&self, topic: &str, payload: &str, direction: &str) {
        let mut ctx = HashMap::new();
        ctx.insert("topic".into(), topic.into());
        ctx.insert("payload".into(), payload.into());
        ctx.insert("direction".into(), direction.into());
        self.fire("topic_publish", ctx);
    }
}

// ── Alert helper (adds as_fields for serialisation) ───────────────────────────

impl Alert {
    /// Return (type_string, details_string) for hook context.
    fn as_fields(&self) -> (&'static str, String) {
        match self {
            Alert::BrokerDisconnected {
                error,
                retry_count,
                backoff_ms,
            } => (
                "broker_disconnected",
                format!(
                    "error={} retry={} backoff_ms={}",
                    error, retry_count, backoff_ms
                ),
            ),
            Alert::BrokerReconnectFailed {
                error,
                retries_exhausted,
            } => (
                "broker_reconnect_failed",
                format!("error={} exhausted={}", error, retries_exhausted),
            ),
            Alert::TlsError { peer, error } => {
                ("tls_error", format!("peer={} error={}", peer, error))
            }
        }
    }
}

// ── Tests ──────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hook_config_validation() {
        let valid = HookConfig {
            name: "test".into(),
            trigger: "session_start".into(),
            command: "echo".into(),
            args: vec!["hello".into()],
            timeout_secs: 10,
            topic_filter: None,
        };
        assert!(valid.validate().is_ok());
    }

    #[test]
    fn test_hook_config_empty_name() {
        let h = HookConfig {
            name: "  ".into(),
            trigger: "session_start".into(),
            command: "echo".into(),
            args: vec![],
            timeout_secs: 10,
            topic_filter: None,
        };
        assert!(h.validate().is_err());
    }

    #[test]
    fn test_hook_config_invalid_trigger() {
        let h = HookConfig {
            name: "test".into(),
            trigger: "invalid_trigger".into(),
            command: "echo".into(),
            args: vec![],
            timeout_secs: 10,
            topic_filter: None,
        };
        assert!(h.validate().is_err());
    }

    #[test]
    fn test_hook_runner_creation_rejects_invalid() {
        let hooks = vec![HookConfig {
            name: "bad".into(),
            trigger: "nope".into(),
            command: "echo".into(),
            args: vec![],
            timeout_secs: 10,
            topic_filter: None,
        }];
        assert!(HookRunner::new(hooks).is_err());
    }

    #[test]
    fn test_topic_matches() {
        assert!(topic_matches_hook("sensors/#", "sensors/temp"));
        assert!(topic_matches_hook("sensors/#", "sensors/a/b/c"));
        assert!(topic_matches_hook("sensors/+", "sensors/temp"));
        assert!(!topic_matches_hook("sensors/+", "sensors/a/b"));
        assert!(topic_matches_hook("#", "anything/goes/here"));
        assert!(topic_matches_hook("sensors/temp", "sensors/temp"));
        assert!(!topic_matches_hook("sensors/temp", "sensors/humidity"));
    }

    #[tokio::test]
    async fn test_fire_does_not_panic_with_empty_hooks() {
        let runner = HookRunner::new(vec![]).expect("create");
        let mut ctx = HashMap::new();
        ctx.insert("test".into(), "value".into());
        runner.fire("session_start", ctx);
        // Should not panic, just log
    }

    #[tokio::test]
    async fn test_echo_hook_runs() {
        let hooks = vec![HookConfig {
            name: "echo-test".into(),
            trigger: "session_start".into(),
            command: "echo".into(),
            args: vec!["hello-from-hook".into()],
            timeout_secs: 5,
            topic_filter: None,
        }];
        let runner = HookRunner::new(hooks).expect("create");
        let mut ctx = HashMap::new();
        ctx.insert("session_id".into(), "42".into());
        // Fire and wait a bit for the task to complete
        runner.fire("session_start", ctx);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        // Echo should succeed — we verify by not panicking
    }

    #[test]
    fn test_alert_as_fields() {
        let alert = Alert::TlsError {
            peer: "1.2.3.4:8888".into(),
            error: "handshake timeout".into(),
        };
        let (ty, details) = alert.as_fields();
        assert_eq!(ty, "tls_error");
        assert!(details.contains("1.2.3.4:8888"));
        assert!(details.contains("handshake timeout"));
    }

    #[test]
    fn test_alert_broker_disconnected() {
        let alert = Alert::BrokerDisconnected {
            error: "timeout".into(),
            retry_count: 3,
            backoff_ms: 800,
        };
        let (ty, details) = alert.as_fields();
        assert_eq!(ty, "broker_disconnected");
        assert!(details.contains("timeout"));
        assert!(details.contains("retry=3"));
        assert!(details.contains("backoff_ms=800"));
    }
}
