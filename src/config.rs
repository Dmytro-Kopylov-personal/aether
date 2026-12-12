use crate::hooks::HookConfig;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub proxy_port: u16,
    pub backend_host: String,
    pub backend_port: u16,
    pub enable_events: bool,
    pub events_file: Option<String>,
    pub events_websocket_enabled: bool,
    pub events_websocket_port: Option<u16>,
    pub tls_enabled: bool,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    pub tls_ca_path: Option<PathBuf>,
    pub tls_client_verification: bool,
    pub backend_tls_enabled: bool,
    pub backend_tls_ca_path: Option<PathBuf>,
    pub backend_tls_insecure: bool,
    pub backend_reconnect_enabled: bool,
    pub backend_reconnect_max_retries: u32,
    pub backend_reconnect_initial_backoff_ms: u64,
    pub backend_reconnect_max_backoff_ms: u64,
    pub shutdown_timeout_secs: u64,
    pub disable_stats: bool,
    pub backend_addresses: Vec<String>,
    pub packet_batch_min: usize,
    pub packet_batch_max: usize,
    pub packet_batch_base: usize,
    pub packet_batch_timeout_ms: u64,
    pub packet_batch_adaptive: bool,
    pub max_connections: usize,
    pub metrics_port: Option<u16>,
    pub metrics_bind: String,
    pub sqlite_enabled: bool,
    pub sqlite_path: Option<String>,
    pub sqlite_retention_days: u64,
    pub http_port: Option<u16>,
    pub http_bind: String,
    pub http_ui_dir: Option<String>,
    /// Comma-separated MQTT topic patterns to capture (e.g. "sensors/+,alerts/#").
    /// If empty/not set, all topics are captured.
    pub capture_topic_filter: Option<String>,
    /// HTTP webhook URL for alert notifications (e.g. "http://localhost:9000/alerts").
    pub alert_webhook_url: Option<String>,
    /// Shared secret for API authentication via Bearer token.
    pub api_key: Option<String>,
    /// Path to file containing the API key (Docker/k8s secrets friendly).
    pub api_key_file: Option<String>,
    /// Per-topic retention rules. Each rule specifies a topic pattern and its
    /// retention in days. Events matching a rule use that rule's retention;
    /// unmatched events use `retention_default_days`.
    #[serde(default)]
    pub retention_rules: Vec<RetentionRule>,
    /// Default retention days for topics not covered by any rule.
    /// When set alongside `sqlite_retention_days`, this overrides the global
    /// default for events that don't match any per-topic rule.
    #[serde(default = "default_retention_days")]
    pub retention_default_days: u64,
    /// Directory of JSON Schema files for payload validation.
    /// Files named `<topic>.json` validate the matching topic's PUBLISH payloads.
    pub schema_dir: Option<String>,
    /// S3/MinIO endpoint URL (e.g. "http://localhost:9000" or "https://s3.amazonaws.com").
    pub s3_endpoint: Option<String>,
    /// S3 bucket name.
    pub s3_bucket: Option<String>,
    /// S3 access key.
    pub s3_access_key: Option<String>,
    /// S3 secret key.
    pub s3_secret_key: Option<String>,
    /// S3 region (e.g. "us-east-1").
    pub s3_region: Option<String>,
    /// Automatically upload session exports to S3 when a session is stopped or exported.
    pub s3_auto_export: bool,
    /// External command hooks that fire on session/alert/export events.
    #[serde(default)]
    pub hooks: Vec<HookConfig>,
    /// Path to a YAML/JSON file containing additional hook definitions.
    pub hooks_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionRule {
    /// MQTT topic pattern with `+` (single-level) and `#` (multi-level) wildcards.
    pub topic: String,
    /// Retention period in days for matching topics.
    pub retention_days: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            proxy_port: 1883,
            backend_host: "localhost".to_string(),
            backend_port: 1884,
            enable_events: false,
            events_file: None,
            events_websocket_enabled: false,
            events_websocket_port: None,
            tls_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_client_verification: false,
            backend_tls_enabled: false,
            backend_tls_ca_path: None,
            backend_tls_insecure: false,
            backend_reconnect_enabled: true,
            backend_reconnect_max_retries: 10,
            backend_reconnect_initial_backoff_ms: 100,
            backend_reconnect_max_backoff_ms: 30_000,
            shutdown_timeout_secs: 30,
            disable_stats: false,
            backend_addresses: Vec::new(),
            packet_batch_min: 1,
            packet_batch_max: 10,
            packet_batch_base: 10,
            packet_batch_timeout_ms: 1,
            packet_batch_adaptive: false,
            max_connections: 10_000,
            metrics_port: None,
            metrics_bind: "127.0.0.1".to_string(),
            sqlite_enabled: false,
            sqlite_path: None,
            sqlite_retention_days: 7,
            http_port: None,
            http_bind: "127.0.0.1".to_string(),
            http_ui_dir: None,
            capture_topic_filter: None,
            alert_webhook_url: None,
            api_key: None,
            api_key_file: None,
            retention_rules: Vec::new(),
            retention_default_days: 7,
            schema_dir: None,
            s3_endpoint: None,
            s3_bucket: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_region: None,
            s3_auto_export: false,
            hooks: Vec::new(),
            hooks_file: None,
        }
    }
}

fn default_retention_days() -> u64 {
    7
}

impl Config {
    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        if let Some(path) = config_path {
            if path.exists() {
                let content = std::fs::read_to_string(path)
                    .with_context(|| format!("Failed to read config file: {}", path.display()))?;
                let config: Config = serde_yaml_ng::from_str(&content)
                    .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
                return Ok(config);
            }

            tracing::warn!(
                path = path.display().to_string(),
                "Config file not found, using defaults"
            );
        }

        Ok(Self::default())
    }
}
