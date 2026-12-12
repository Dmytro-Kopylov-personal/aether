use crate::alerting::{send_alert, Alert, AlertSender};
use crate::config::Config;
use crate::events::{
    create_event_emitter_with_transport, session_aware::SessionAwareEmitter, Direction, Event,
    EventEmitter, EventKind, FilteredEmitter, NoOpEventEmitter, TlsEvent, TopicFilter,
};
use crate::hooks::HookRunner;
use crate::proxy::stats::StatsManager;
use crate::proxy::tls::{accept_tls, create_tls_acceptor, load_tls_server_config};
use crate::proxy::ConnectionHandler;
use crate::session::SessionManager;
use crate::storage::SqliteTransport;
use anyhow::{Context, Result};
use std::collections::HashSet;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::signal;
use tokio::sync::{broadcast, Mutex, Semaphore};
use tokio::time::timeout;
use tracing::{error, info, warn};

fn find_available_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|addr| addr.port())
        .unwrap_or(9001)
}

pub async fn start(config: Config) -> Result<()> {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", config.proxy_port))
        .await
        .with_context(|| format!("Failed to bind to port {}", config.proxy_port))?;
    let config = Arc::new(config);

    let tls_acceptor = if config.tls_enabled {
        let (cert_path, key_path) = match (&config.tls_cert_path, &config.tls_key_path) {
            (Some(c), Some(k)) => (c, k),
            _ => {
                anyhow::bail!("TLS enabled (--tls-enabled) requires both --tls-cert and --tls-key")
            }
        };
        info!(port = config.proxy_port, cert = %cert_path.display(), "Aether proxy listening for TLS connections");
        let server_config = load_tls_server_config(
            cert_path,
            key_path,
            config.tls_client_verification,
            config.tls_ca_path.as_deref(),
        )?;
        Some(create_tls_acceptor(server_config))
    } else {
        info!(
            port = config.proxy_port,
            "Aether proxy listening for connections"
        );
        None
    };

    let mut sqlite_store: Option<Arc<crate::storage::SqliteStore>> = None;

    let event_emitter: Arc<dyn EventEmitter> = if config.enable_events {
        let mut transports: Vec<Arc<dyn crate::events::transport::EventTransport>> = Vec::new();

        // SQLite transport
        if config.sqlite_enabled {
            let db_path = config
                .sqlite_path
                .clone()
                .unwrap_or_else(|| "aether.db".to_string());
            match SqliteTransport::new(
                &db_path,
                config.sqlite_retention_days,
                config.retention_rules.clone(),
                config.retention_default_days,
            ) {
                Ok((transport, store)) => {
                    sqlite_store = Some(store);
                    transports
                        .push(Arc::new(transport)
                            as Arc<dyn crate::events::transport::EventTransport>);
                    info!(path = %db_path, "SQLite event capture enabled");
                }
                Err(e) => warn!(error = %e, "Failed to create SQLite transport"),
            }
        }

        if let Some(events_file) = &config.events_file {
            match crate::events::FileTransport::new(events_file.clone()) {
                Ok(transport) => transports.push(transport),
                Err(e) => warn!(error = %e, events_file, "Failed to create event file transport"),
            }
        }
        if config.events_websocket_enabled {
            let api_key = config.api_key.clone();
            let broadcaster = Arc::new(crate::events::WebSocketBroadcaster::with_api_key(
                api_key.clone(),
            ));
            let ws_port = config
                .events_websocket_port
                .unwrap_or_else(find_available_port);
            match crate::events::start_websocket_server(ws_port, broadcaster.clone(), api_key).await
            {
                Ok(_handle) => transports.push(Arc::new(crate::events::WebSocketTransport::new(
                    broadcaster,
                ))),
                Err(e) => warn!(error = %e, "Failed to start WebSocket event server"),
            }
        }
        let transport = match transports.len() {
            0 => None,
            1 => Some(transports.remove(0)),
            _ => Some(Arc::new(crate::events::MultiTransport::new(transports))
                as Arc<dyn crate::events::transport::EventTransport>),
        };
        create_event_emitter_with_transport(transport)
    } else {
        Arc::new(NoOpEventEmitter)
    };

    // Session manager (requires SQLite)
    let session_manager: Option<Arc<SessionManager>> = sqlite_store
        .as_ref()
        .map(|store| Arc::new(SessionManager::new(store.as_ref().clone())));

    // Wrap emitter with session awareness on the hot path
    let event_emitter: Arc<dyn EventEmitter> = if let Some(ref sm) = session_manager {
        Arc::new(SessionAwareEmitter::new(
            event_emitter,
            sm.active_session_id_arc(),
        ))
    } else {
        event_emitter
    };

    // Outermost: topic-based capture filter (optional)
    let topic_filter = config
        .capture_topic_filter
        .as_deref()
        .and_then(TopicFilter::parse);
    if topic_filter.is_some() {
        info!(
            filter = config.capture_topic_filter.as_deref().unwrap_or(""),
            "Topic-based capture filter enabled"
        );
    }
    let event_emitter: Arc<dyn EventEmitter> =
        Arc::new(FilteredEmitter::new(event_emitter, topic_filter));

    // Hook runner (external command hooks)
    let hook_runner: Option<Arc<HookRunner>> = {
        let mut hooks = config.hooks.clone();
        if let Some(ref hooks_file) = config.hooks_file {
            match std::fs::read_to_string(hooks_file) {
                Ok(content) => {
                    let file_hooks: Result<Vec<crate::hooks::HookConfig>, _> =
                        serde_yaml_ng::from_str(&content);
                    match file_hooks {
                        Ok(mut fh) => {
                            hooks.append(&mut fh);
                            info!(path = %hooks_file, count = hooks.len(), "Loaded hooks from file");
                        }
                        Err(e) => {
                            warn!(error = %e, path = %hooks_file, "Failed to parse hooks file");
                        }
                    }
                }
                Err(e) => warn!(error = %e, path = %hooks_file, "Failed to read hooks file"),
            }
        }
        if hooks.is_empty() {
            None
        } else {
            match HookRunner::new(hooks) {
                Ok(runner) => Some(Arc::new(runner)),
                Err(e) => {
                    warn!(error = %e, "Failed to create hook runner, hooks disabled");
                    None
                }
            }
        }
    };

    // Alert sender (optional webhook for critical events)
    let alert_sender: Option<Arc<AlertSender>> = config
        .alert_webhook_url
        .as_deref()
        .and_then(AlertSender::from_url)
        .map(|s| Arc::new(s.with_hook_runner(hook_runner.clone())));
    if alert_sender.is_some() {
        info!(
            url = %crate::util::redact_url_credentials(config.alert_webhook_url.as_deref().unwrap_or("")),
            "Alert webhook configured"
        );
    }

    // Cloud storage (S3/MinIO) — only when auto-export is enabled
    let cloud_storage: Option<Arc<dyn crate::cloud::CloudStorage>> = match (
        config.s3_auto_export,
        config.s3_endpoint.as_deref(),
        config.s3_bucket.as_deref(),
        config.s3_access_key.as_deref(),
        config.s3_secret_key.as_deref(),
        config.s3_region.as_deref(),
    ) {
        (true, Some(endpoint), Some(bucket), Some(ak), Some(sk), Some(region)) => {
            match crate::cloud::S3Storage::new(
                endpoint.to_string(),
                bucket.to_string(),
                ak.to_string(),
                sk.to_string(),
                region.to_string(),
            ) {
                Ok(s3) => {
                    info!(endpoint = %endpoint, bucket = %bucket, "Cloud storage (S3/MinIO) configured");
                    Some(Arc::new(s3) as Arc<dyn crate::cloud::CloudStorage>)
                }
                Err(e) => {
                    warn!(error = %e, "Failed to create S3 storage, cloud uploads disabled");
                    None
                }
            }
        }
        _ => None,
    };
    // HTTP API + UI server
    if let (Some(http_port), Some(store)) = (config.http_port, sqlite_store) {
        let http_bind = config.http_bind.clone();
        let ui_dir = config.http_ui_dir.clone();
        let sm = session_manager.clone();
        let api_key = config.api_key.clone();
        let cs = cloud_storage.clone();
        let hr = hook_runner.clone();
        tokio::spawn(async move {
            if let Err(e) = crate::http::start_http_server(
                &http_bind,
                http_port,
                ui_dir.as_deref(),
                store,
                sm,
                api_key.as_deref(),
                cs,
                hr,
            )
            .await
            {
                tracing::error!(error = %e, "HTTP server error");
            }
        });
        info!(bind = %config.http_bind, port = http_port, "HTTP API + UI server started");
    }

    // Schema validator (optional)
    let schema_validator: Option<Arc<crate::validation::SchemaValidator>> =
        if let Some(ref dir) = config.schema_dir {
            match crate::validation::SchemaValidator::load_from_dir(std::path::Path::new(dir)) {
                Ok(v) => {
                    info!(dir = %dir, "Schema validation enabled");
                    Some(Arc::new(v))
                }
                Err(e) => {
                    warn!(error = %e, dir = %dir, "Failed to load schema validator");
                    None
                }
            }
        } else {
            None
        };

    let stats_manager = Arc::new(StatsManager::new());
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel::<()>(1);
    let active_connections: Arc<Mutex<HashSet<SocketAddr>>> = Arc::new(Mutex::new(HashSet::new()));

    let shutdown_tx_clone = shutdown_tx.clone();
    tokio::spawn(async move {
        let ctrl_c = async {
            signal::ctrl_c()
                .await
                .expect("Failed to install Ctrl+C handler");
        };
        #[cfg(unix)]
        let terminate = async {
            signal::unix::signal(signal::unix::SignalKind::terminate())
                .expect("Failed to install signal handler")
                .recv()
                .await;
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();
        tokio::select! {
            _ = ctrl_c => info!("Received SIGINT (Ctrl+C), initiating graceful shutdown"),
            _ = terminate => info!("Received SIGTERM, initiating graceful shutdown"),
        }
        let _ = shutdown_tx_clone.send(());
    });

    let sem = Arc::new(Semaphore::new(config.max_connections));
    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => break,
            result = listener.accept() => match result {
                Ok((mut stream, addr)) => {
                    if shutdown_rx.try_recv().is_ok() {
                        let _ = stream.shutdown().await;
                        continue;
                    }
                    let permit = match sem.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            warn!(max = config.max_connections, "Connection limit reached, rejecting");
                            let _ = stream.shutdown().await;
                            continue;
                        }
                    };
                    active_connections.lock().await.insert(addr);
                    metrics::gauge!("aether_connections_active").increment(1.0);

                    let config_clone = config.clone();
                    let event_emitter_clone = event_emitter.clone();
                    let alert_sender_clone = alert_sender.clone();
                    let tls_acceptor_clone = tls_acceptor.clone();
                    let active_connections_clone = active_connections.clone();
                    let stats_manager_clone = stats_manager.clone();
                    let schema_validator_clone = schema_validator.clone();

                    tokio::spawn(async move {
                        use crate::proxy::connection::ClientStream;
                        let _permit = permit;
                        let connection_id = format!("{}", addr);
                        let client_stream = if let Some(acceptor) = tls_acceptor_clone {
                            event_emitter_clone.emit(Event::new(connection_id.clone(), Direction::Inbound, EventKind::Tls(TlsEvent::new("handshake_start".to_string()))));
                            let handshake_result = match timeout(Duration::from_secs(10), accept_tls(&acceptor, stream)).await {
                                Ok(res) => res,
                                Err(_) => Err(anyhow::anyhow!("TLS handshake timed out after 10s")),
                            };
                            match handshake_result {
                                Ok(tls_stream) => {
                                    event_emitter_clone.emit(Event::new(connection_id.clone(), Direction::Inbound, EventKind::Tls(TlsEvent::new("handshake_complete".to_string()))));
                                    ClientStream::TlsServer(Box::new(tls_stream))
                                }
                                Err(e) => {
                                    error!(error = %e, peer_addr = %addr, "TLS handshake failed");
                                    event_emitter_clone.emit(Event::new(connection_id.clone(), Direction::Inbound, EventKind::Tls(TlsEvent::new("handshake_failure".to_string()).with_error(e.to_string()))));
                                    send_alert(&alert_sender_clone, Alert::TlsError { peer: format!("{}", addr), error: e.to_string() });
                                    active_connections_clone.lock().await.remove(&addr);
                                    metrics::gauge!("aether_connections_active").decrement(1.0);
                                    return;
                                }
                            }
                        } else {
                            ClientStream::Tcp(stream)
                        };

                        let handler = ConnectionHandler::new_with_stream(config_clone, client_stream, addr, event_emitter_clone, alert_sender_clone, stats_manager_clone.clone(), schema_validator_clone);
                        let result = handler.handle().await;
                        active_connections_clone.lock().await.remove(&addr);
                        metrics::gauge!("aether_connections_active").decrement(1.0);
                        stats_manager_clone.remove_connection(&connection_id).await;
                        if let Err(e) = result {
                            error!(error = %e, peer_addr = %addr, "Connection handler error");
                            stats_manager_clone.record_error(&connection_id).await;
                        }
                    });
                }
                Err(e) => {
                    if shutdown_rx.try_recv().is_ok() { break; }
                    error!(error = %e, "Failed to accept connection");
                }
            }
        }
    }

    let shutdown_timeout = Duration::from_secs(config.shutdown_timeout_secs);
    let wait_result = timeout(shutdown_timeout, async {
        loop {
            let active_count = active_connections.lock().await.len();
            if active_count == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await;

    if wait_result.is_err() {
        let remaining = active_connections.lock().await.len();
        warn!(
            timeout_secs = config.shutdown_timeout_secs,
            remaining_connections = remaining,
            "Shutdown timeout reached, forcing shutdown"
        );
    }

    drop(event_emitter);
    Ok(())
}
