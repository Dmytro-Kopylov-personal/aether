//! Multi-transport wrapper for sending events to multiple transports simultaneously

use crate::events::transport::EventTransport;
use crate::events::Event;
use async_trait::async_trait;
use std::sync::Arc;

/// Transport that sends events to multiple transports
pub struct MultiTransport {
    transports: Vec<Arc<dyn EventTransport>>,
}

impl MultiTransport {
    pub fn new(transports: Vec<Arc<dyn EventTransport>>) -> Self {
        Self { transports }
    }
}

#[async_trait]
impl EventTransport for MultiTransport {
    async fn send(&self, event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Send to all transports (non-blocking, errors are logged but don't stop others)
        for transport in &self.transports {
            if let Err(e) = transport.send(event.clone()).await {
                tracing::warn!(error = %e, "Failed to send event to transport");
            }
        }
        Ok(())
    }
}
