//! Event system for MQTT capture and streaming.

mod emitter;
mod multi_transport;
mod queue;
mod schema;
pub mod session_aware;
pub mod topic_filter;
pub mod transport;
mod websocket;

pub use emitter::{EventEmitter, NoOpEventEmitter};
pub use multi_transport::MultiTransport;
pub use queue::EventQueue;
pub use schema::{
    ConnectionEvent, Direction, Event, EventKind, MqttEvent, TlsEvent, TransportEvent,
    ValidationEvent,
};
pub use topic_filter::{FilteredEmitter, TopicFilter};
pub use transport::{EventTransport, FileTransport};
pub use websocket::{start_websocket_server, WebSocketBroadcaster, WebSocketTransport};

use std::sync::Arc;
use tokio::sync::mpsc;

const EVENT_QUEUE_CAPACITY: usize = 1024;

#[allow(dead_code)]
pub fn create_event_emitter() -> Arc<dyn EventEmitter> {
    create_event_emitter_with_transport(None)
}

pub fn create_event_emitter_with_transport(
    transport: Option<Arc<dyn EventTransport>>,
) -> Arc<dyn EventEmitter> {
    let (tx, rx) = mpsc::channel(EVENT_QUEUE_CAPACITY);
    let transport: Arc<dyn EventTransport> = transport.unwrap_or_else(|| Arc::new(NoOpTransport));

    tokio::spawn(async move {
        let mut queue = EventQueue::new(rx);
        while let Some(event) = queue.next().await {
            if let Err(e) = transport.send(event).await {
                tracing::warn!(error = %e, "Failed to send event to transport");
            }
        }
    });

    Arc::new(EventEmitterImpl { sender: tx })
}

struct EventEmitterImpl {
    sender: mpsc::Sender<Event>,
}

impl EventEmitter for EventEmitterImpl {
    fn emit(&self, event: Event) {
        if let Err(e) = self.sender.try_send(event) {
            tracing::warn!(error = %e, "Failed to emit event");
        }
    }
}

struct NoOpTransport;

#[async_trait::async_trait]
impl EventTransport for NoOpTransport {
    async fn send(&self, _event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
}
