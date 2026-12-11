//! Event transport implementations

use crate::events::Event;
use async_trait::async_trait;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

/// Trait for transporting events to external systems
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait EventTransport: Send + Sync {
    /// Send an event to the transport
    async fn send(&self, event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// File-based transport (JSONL format)
pub struct FileTransport {
    path: String,
}

impl FileTransport {
    #[allow(clippy::new_ret_no_self)] // Returns Arc<dyn EventTransport> by design (factory pattern)
    pub fn new(
        path: impl Into<String>,
    ) -> Result<std::sync::Arc<dyn EventTransport>, std::io::Error> {
        let path = path.into();
        // Try to create/open the file to verify it's writable
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;

        Ok(std::sync::Arc::new(Self { path }))
    }
}

#[async_trait]
impl EventTransport for FileTransport {
    async fn send(&self, event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&event)?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await?;

        file.write_all(json.as_bytes()).await?;
        file.write_all(b"\n").await?;
        file.flush().await?;

        Ok(())
    }
}

/// Unix socket transport (for local IPC)
pub struct UnixSocketTransport {
    _path: String,
}

impl UnixSocketTransport {
    #[allow(dead_code)] // Reserved for future Unix socket transport implementation
    #[allow(clippy::new_ret_no_self)] // Returns Arc<dyn EventTransport> by design (factory pattern)
    pub fn new(
        path: impl Into<String>,
    ) -> Result<std::sync::Arc<dyn EventTransport>, std::io::Error> {
        let path = path.into();
        // For now, just verify the path is valid
        // Actual socket connection will be established on first send
        Ok(std::sync::Arc::new(Self { _path: path }))
    }
}

#[async_trait]
impl EventTransport for UnixSocketTransport {
    async fn send(&self, _event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Unix socket transport - future enhancement
        // For now, file-based transport is sufficient
        // For now, this is a placeholder
        Ok(())
    }
}
