use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;

fn install_crypto_provider() {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install default crypto provider");
}

mod alerting;
mod cloud;
mod config;
mod events;
mod hooks;
mod http;
mod metrics;
mod proxy;
mod session;
mod storage;
mod util;
mod validation;

use config::Config;

#[derive(Parser, Debug)]
#[command(name = "aether", version)]
#[command(
    about = "High-performance MQTT capture proxy with WebSocket streaming, SQLite capture, and HTTP API"
)]
struct Args {
    /// Path to YAML config file (CLI flags override config values)
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// Port the MQTT proxy listens on
    #[arg(long)]
    proxy_port: Option<u16>,
    /// Hostname or IP of the upstream MQTT broker
    #[arg(long)]
    backend_host: Option<String>,
    /// Port of the upstream MQTT broker
    #[arg(long)]
    backend_port: Option<u16>,
    /// Accept TLS connections from MQTT clients (requires --tls-cert and --tls-key)
    #[arg(long)]
    tls_enabled: bool,
    /// Path to TLS server certificate (PEM)
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// Path to TLS server private key (PEM)
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// Path to CA bundle used to verify client certificates
    #[arg(long)]
    tls_ca: Option<PathBuf>,
    /// Require and verify MQTT client certificates (requires --tls-ca)
    #[arg(long)]
    tls_client_verification: bool,
    /// Connect to the upstream broker over TLS
    #[arg(long)]
    backend_tls_enabled: bool,
    /// Path to CA bundle for verifying the upstream broker certificate
    #[arg(long)]
    backend_tls_ca: Option<PathBuf>,
    /// Skip verification of the upstream broker certificate (insecure)
    #[arg(long)]
    backend_tls_insecure: bool,
    /// Capture and emit MQTT events (connect, publish, subscribe, ...)
    #[arg(long)]
    enable_events: bool,
    /// Append captured events to this JSONL file
    #[arg(long)]
    events_file: Option<String>,
    /// Serve captured events over WebSocket
    #[arg(long)]
    events_websocket_enabled: bool,
    /// Port for the events WebSocket server
    #[arg(long)]
    events_websocket_port: Option<u16>,
    /// Disable connection and throughput statistics tracking
    #[arg(long)]
    disable_stats: bool,
    /// Maximum packets to batch before forwarding (performance tuning)
    #[arg(long)]
    packet_batch_max: Option<usize>,
    /// Minimum batch size that ends the adaptive phase (performance tuning)
    #[arg(long)]
    packet_batch_min: Option<usize>,
    /// Base batch size for adaptive batching (performance tuning)
    #[arg(long)]
    packet_batch_base: Option<usize>,
    /// Enable adaptive packet batching (performance tuning)
    #[arg(long)]
    packet_batch_adaptive: bool,
    /// Comma-separated list of upstream broker addresses for failover (rotated on reconnect)
    #[arg(long, value_delimiter = ',')]
    backend_addresses: Vec<String>,
    /// Log output format: text or json
    #[arg(long, default_value = "text")]
    log_format: String,
    /// Maximum number of concurrent client connections
    #[arg(long, default_value = "10000")]
    max_connections: usize,
    /// Port for the Prometheus metrics endpoint (/metrics)
    #[arg(long)]
    metrics_port: Option<u16>,
    /// Bind address for the Prometheus metrics server (default: 127.0.0.1)
    #[arg(long)]
    metrics_bind: Option<String>,
    /// Store captured events in SQLite
    #[arg(long)]
    sqlite_enabled: bool,
    /// Path to the SQLite database file
    #[arg(long)]
    sqlite_path: Option<String>,
    /// Days to retain events in SQLite
    #[arg(long)]
    sqlite_retention_days: Option<u64>,
    /// Port for the HTTP API and web UI
    #[arg(long)]
    http_port: Option<u16>,
    /// Bind address for the HTTP API and web UI server (default: 127.0.0.1)
    #[arg(long)]
    http_bind: Option<String>,
    /// Directory containing custom web UI files (defaults to embedded UI)
    #[arg(long)]
    http_ui_dir: Option<String>,
    /// Only capture events matching this topic filter (MQTT wildcards supported)
    #[arg(long)]
    capture_topic_filter: Option<String>,
    /// Webhook URL for alert notifications
    #[arg(long)]
    alert_webhook_url: Option<String>,
    /// API key required for HTTP API requests (except /api/health)
    #[arg(long)]
    api_key: Option<String>,
    /// Read the API key from this file
    #[arg(long)]
    api_key_file: Option<String>,
    /// Per-topic retention rules: "topic=days" pairs separated by commas.
    /// e.g. "sensors/#=30,debug/#=1"
    #[arg(long, value_delimiter = ',')]
    retention_rules: Vec<String>,
    /// Default retention days for topics not covered by any rule
    #[arg(long)]
    retention_default_days: Option<u64>,
    /// Directory of JSON Schema files for payload validation
    #[arg(long)]
    schema_dir: Option<String>,
    /// S3/MinIO endpoint URL
    #[arg(long)]
    s3_endpoint: Option<String>,
    /// S3 bucket name
    #[arg(long)]
    s3_bucket: Option<String>,
    /// S3 access key
    #[arg(long)]
    s3_access_key: Option<String>,
    /// S3 secret key
    #[arg(long)]
    s3_secret_key: Option<String>,
    /// S3 region
    #[arg(long)]
    s3_region: Option<String>,
    /// Automatically upload exports to S3
    #[arg(long)]
    s3_auto_export: bool,
    /// Path to YAML/JSON file with additional hook definitions
    #[arg(long)]
    hooks_file: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    install_crypto_provider();
    let args = Args::parse();
    if args.log_format == "json" {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }

    let mut config = Config::load(args.config.as_deref())?;

    if let Some(port) = args.proxy_port {
        config.proxy_port = port;
    }
    if let Some(host) = args.backend_host {
        config.backend_host = host;
    }
    if let Some(port) = args.backend_port {
        config.backend_port = port;
    }
    if args.tls_enabled {
        config.tls_enabled = true;
    }
    if let Some(path) = args.tls_cert {
        config.tls_cert_path = Some(path);
    }
    if let Some(path) = args.tls_key {
        config.tls_key_path = Some(path);
    }
    if let Some(path) = args.tls_ca {
        config.tls_ca_path = Some(path);
    }
    if args.tls_client_verification {
        config.tls_client_verification = true;
    }
    if args.backend_tls_enabled {
        config.backend_tls_enabled = true;
    }
    if let Some(path) = args.backend_tls_ca {
        config.backend_tls_ca_path = Some(path);
    }
    if args.backend_tls_insecure {
        config.backend_tls_insecure = true;
    }
    if args.enable_events {
        config.enable_events = true;
    }
    if let Some(path) = args.events_file {
        config.events_file = Some(path);
    }
    if args.events_websocket_enabled {
        config.events_websocket_enabled = true;
    }
    if let Some(port) = args.events_websocket_port {
        config.events_websocket_port = Some(port);
    }
    if args.disable_stats {
        config.disable_stats = true;
    }
    if !args.backend_addresses.is_empty() {
        config.backend_addresses = args.backend_addresses;
    }
    if let Some(value) = args.packet_batch_max {
        config.packet_batch_max = value;
    }
    if let Some(value) = args.packet_batch_min {
        config.packet_batch_min = value;
    }
    if let Some(value) = args.packet_batch_base {
        config.packet_batch_base = value;
    }
    if args.packet_batch_adaptive {
        config.packet_batch_adaptive = true;
    }
    config.max_connections = args.max_connections;
    if let Some(port) = args.metrics_port {
        config.metrics_port = Some(port);
    }
    if let Some(bind) = args.metrics_bind {
        config.metrics_bind = bind;
    }
    if args.sqlite_enabled {
        config.sqlite_enabled = true;
    }
    if let Some(path) = args.sqlite_path {
        config.sqlite_path = Some(path);
    }
    if let Some(days) = args.sqlite_retention_days {
        config.sqlite_retention_days = days;
    }
    if let Some(port) = args.http_port {
        config.http_port = Some(port);
    }
    if let Some(bind) = args.http_bind {
        config.http_bind = bind;
    }
    if let Some(dir) = args.http_ui_dir {
        config.http_ui_dir = Some(dir);
    }
    if let Some(filter) = args.capture_topic_filter {
        config.capture_topic_filter = Some(filter);
    }
    if let Some(url) = args.alert_webhook_url {
        config.alert_webhook_url = Some(url);
    }
    if let Some(key) = args.api_key {
        config.api_key = Some(key);
    }
    if let Some(path) = args.api_key_file {
        config.api_key_file = Some(path);
    }
    // Parse per-topic retention rules from CLI: "topic=days" pairs
    if !args.retention_rules.is_empty() {
        let mut rules = Vec::new();
        for entry in &args.retention_rules {
            if let Some((topic, days_str)) = entry.rsplit_once('=') {
                if let Ok(days) = days_str.parse::<u64>() {
                    rules.push(config::RetentionRule {
                        topic: topic.to_string(),
                        retention_days: days,
                    });
                } else {
                    anyhow::bail!("Invalid retention rule (days must be number): {}", entry);
                }
            } else {
                anyhow::bail!(
                    "Invalid retention rule format: {} (expected \"topic=days\")",
                    entry
                );
            }
        }
        config.retention_rules = rules;
    }
    if let Some(days) = args.retention_default_days {
        config.retention_default_days = days;
    }
    if let Some(ref dir) = args.schema_dir {
        config.schema_dir = Some(dir.clone());
    }
    if let Some(ref ep) = args.s3_endpoint {
        config.s3_endpoint = Some(ep.clone());
    }
    if let Some(ref b) = args.s3_bucket {
        config.s3_bucket = Some(b.clone());
    }
    if let Some(ref ak) = args.s3_access_key {
        config.s3_access_key = Some(ak.clone());
    }
    if let Some(ref sk) = args.s3_secret_key {
        config.s3_secret_key = Some(sk.clone());
    }
    if let Some(ref r) = args.s3_region {
        config.s3_region = Some(r.clone());
    }
    if args.s3_auto_export {
        config.s3_auto_export = true;
    }
    if let Some(ref path) = args.hooks_file {
        config.hooks_file = Some(path.clone());
    }
    // Resolve API key from file if specified (fail closed if unreadable or empty)
    if let Some(ref path) = config.api_key_file {
        let key = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read --api-key-file: {}", path))?;
        let key = key.trim().to_string();
        if key.is_empty() {
            anyhow::bail!("--api-key-file {} is empty", path);
        }
        config.api_key = Some(key);
    }

    if config.tls_enabled {
        match (&config.tls_cert_path, &config.tls_key_path) {
            (None, _) => anyhow::bail!("--tls-enabled requires --tls-cert <PATH>"),
            (_, None) => anyhow::bail!("--tls-enabled requires --tls-key <PATH>"),
            (Some(cert), Some(key)) => {
                if !cert.exists() {
                    anyhow::bail!("TLS cert not found: {} (check --tls-cert)", cert.display());
                }
                if !key.exists() {
                    anyhow::bail!("TLS key not found: {} (check --tls-key)", key.display());
                }
            }
        }
    }
    if config.tls_client_verification {
        match &config.tls_ca_path {
            None => anyhow::bail!("--tls-client-verification requires --tls-ca <PATH>"),
            Some(ca) if !ca.exists() => {
                anyhow::bail!("TLS CA not found: {} (check --tls-ca)", ca.display())
            }
            _ => {}
        }
    }

    tracing::info!(
        proxy_port = config.proxy_port,
        backend = %format!("{}:{}", config.backend_host, config.backend_port),
        "Starting Aether proxy"
    );
    tracing::info!(
        tls = config.tls_enabled,
        backend_tls = config.backend_tls_enabled,
        events = config.enable_events,
        stats_disabled = config.disable_stats,
        "Feature flags"
    );

    if let Some(port) = config.metrics_port {
        metrics::start_metrics_server(&config.metrics_bind, port)?;
    }

    proxy::start(config).await
}
