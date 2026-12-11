//! WebSocket transport for real-time event streaming

use crate::events::Event;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, RwLock};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_hdr_async, WebSocketStream};
use tracing::{debug, error, info, warn};

/// WebSocket broadcaster for events
pub struct WebSocketBroadcaster {
    /// Broadcast channel for events (MessagePack encoded)
    tx: broadcast::Sender<Vec<u8>>,
    /// Connected clients
    clients: Arc<RwLock<HashMap<u64, ClientHandle>>>,
    /// Next client ID
    next_client_id: Arc<RwLock<u64>>,
    /// Optional API key for authentication
    api_key: Option<String>,
}

struct ClientHandle {
    #[allow(dead_code)] // Reserved for future client management features
    id: u64,
    _task: tokio::task::JoinHandle<()>,
}

impl WebSocketBroadcaster {
    /// Create a new WebSocket broadcaster
    pub fn new() -> Self {
        Self::with_api_key(None)
    }

    /// Create a new WebSocket broadcaster with optional API key authentication
    pub fn with_api_key(api_key: Option<String>) -> Self {
        let (tx, _rx) = broadcast::channel(10000);

        Self {
            tx,
            clients: Arc::new(RwLock::new(HashMap::new())),
            next_client_id: Arc::new(RwLock::new(0)),
            api_key,
        }
    }

    /// Broadcast an event to all connected clients (JSON text frame)
    pub async fn broadcast(
        &self,
        event: &Event,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Fast path: Skip encoding if no clients connected
        if self.tx.receiver_count() == 0 {
            return Ok(());
        }

        // Encode event as JSON — native browser compatible
        let json = serde_json::to_vec(event)
            .map_err(|e| format!("Failed to encode event as JSON: {}", e))?;

        let _ = self.tx.send(json);
        Ok(())
    }

    /// Get number of connected clients
    #[allow(dead_code)] // Public API for future monitoring features
    pub async fn client_count(&self) -> usize {
        self.clients.read().await.len()
    }

    /// Add a new client connection
    // tungstenite's accept_hdr_async callback requires the error type to be
    // convertible into tungstenite::Error, so the response cannot be boxed.
    #[allow(clippy::result_large_err)]
    pub async fn add_client(&self, stream: TcpStream, peer_addr: std::net::SocketAddr) {
        let mut client_id_guard = self.next_client_id.write().await;
        let client_id = *client_id_guard;
        *client_id_guard += 1;
        drop(client_id_guard);

        let api_key = self.api_key.clone();
        let ws_stream = match accept_hdr_async(stream, move |req: &Request, resp: Response| {
            if let Some(ref key) = api_key {
                let token_ok = req.uri().query().is_some_and(|qs| {
                    qs.split('&').any(|p| {
                        p.strip_prefix("token=").is_some_and(|v| {
                            crate::util::constant_time_eq(v.as_bytes(), key.as_bytes())
                        })
                    })
                });
                if !token_ok {
                    return Err(Response::builder()
                        .status(StatusCode::UNAUTHORIZED)
                        .body(Some("Unauthorized".to_string()))
                        .unwrap());
                }
            }
            Ok(resp)
        })
        .await
        {
            Ok(ws) => ws,
            Err(e) => {
                warn!(error = %e, peer = %peer_addr, "Failed to accept WebSocket connection");
                return;
            }
        };

        info!(client_id, peer = %peer_addr, "WebSocket client connected");

        let clients = self.clients.clone();
        let client_id_for_task = client_id;

        let rx = self.tx.subscribe();
        let task = tokio::spawn(async move {
            Self::handle_client(
                ws_stream,
                client_id_for_task,
                peer_addr,
                rx,
                clients.clone(),
            )
            .await;
        });

        self.clients.write().await.insert(
            client_id,
            ClientHandle {
                id: client_id,
                _task: task,
            },
        );
    }

    async fn handle_client(
        ws_stream: WebSocketStream<TcpStream>,
        client_id: u64,
        peer_addr: std::net::SocketAddr,
        mut rx: broadcast::Receiver<Vec<u8>>,
        clients: Arc<RwLock<HashMap<u64, ClientHandle>>>,
    ) {
        // Split WebSocket stream into sender and receiver
        let (mut ws_sender, mut ws_receiver) = ws_stream.split();

        let send_task = tokio::spawn(async move {
            while let Ok(event_data) = rx.recv().await {
                if ws_sender
                    .send(Message::Text(
                        String::from_utf8_lossy(&event_data).into_owned(),
                    ))
                    .await
                    .is_err()
                {
                    break; // Client disconnected
                }
            }
        });

        // Handle incoming messages (ping/pong, close, etc.)
        let receive_task = tokio::spawn(async move {
            while let Some(msg) = ws_receiver.next().await {
                match msg {
                    Ok(Message::Close(_)) => {
                        debug!(client_id, "Client sent close frame");
                        break;
                    }
                    Ok(Message::Ping(_data)) => {
                        // Echo pong (handled by tokio-tungstenite automatically)
                        debug!(client_id, "Received ping");
                    }
                    Ok(Message::Pong(_)) => {
                        debug!(client_id, "Received pong");
                    }
                    Ok(Message::Text(_)) | Ok(Message::Binary(_)) => {
                        // Client can send filter commands here in the future
                        debug!(client_id, "Received message from client");
                    }
                    Err(e) => {
                        warn!(client_id, error = %e, "WebSocket error");
                        break;
                    }
                    _ => {}
                }
            }
        });

        // Wait for either task to complete
        tokio::select! {
            _ = send_task => {
                debug!(client_id, "Send task completed");
            }
            _ = receive_task => {
                debug!(client_id, "Receive task completed");
            }
        }

        // Clean up client
        clients.write().await.remove(&client_id);
        info!(client_id, peer = %peer_addr, "WebSocket client disconnected");
    }
}

impl Default for WebSocketBroadcaster {
    fn default() -> Self {
        Self::new()
    }
}

/// WebSocket transport implementation
pub struct WebSocketTransport {
    broadcaster: Arc<WebSocketBroadcaster>,
}

impl WebSocketTransport {
    pub fn new(broadcaster: Arc<WebSocketBroadcaster>) -> Self {
        Self { broadcaster }
    }
}

#[async_trait]
impl crate::events::transport::EventTransport for WebSocketTransport {
    async fn send(&self, event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.broadcaster.broadcast(&event).await
    }
}

/// Start WebSocket server for event streaming.
///
/// If `api_key` is set, clients must pass `?token=<key>` in the WebSocket URL.
pub async fn start_websocket_server(
    port: u16,
    broadcaster: Arc<WebSocketBroadcaster>,
    api_key: Option<String>,
) -> Result<tokio::task::JoinHandle<()>, Box<dyn std::error::Error + Send + Sync>> {
    if api_key.is_some() {
        info!(port, "WebSocket authentication enabled (token query param)");
    }
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port))
        .await
        .map_err(|e| format!("Failed to bind WebSocket server to port {}: {}", port, e))?;

    info!(
        port,
        "WebSocket event server listening on ws://127.0.0.1:{}", port
    );

    let handle = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, peer_addr)) => {
                    broadcaster.add_client(stream, peer_addr).await;
                }
                Err(e) => {
                    error!(error = %e, "Failed to accept WebSocket connection");
                }
            }
        }
    });

    Ok(handle)
}
