//! Buffer pooling for zero-allocation packet handling
//!
//! This module provides a buffer pool to reuse BytesMut buffers and reduce allocations.

use bytes::BytesMut;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Buffer pool for reusing BytesMut buffers
pub struct BufferPool {
    buffers: Arc<Mutex<Vec<BytesMut>>>,
    capacity: usize,
}

impl BufferPool {
    /// Create a new buffer pool with the specified capacity
    pub fn new(capacity: usize) -> Self {
        Self {
            buffers: Arc::new(Mutex::new(Vec::new())),
            capacity,
        }
    }
    
    /// Get a buffer from the pool (or create a new one if pool is empty)
    pub async fn get(&self) -> BytesMut {
        let mut buffers = self.buffers.lock().await;
        buffers.pop().unwrap_or_else(|| BytesMut::with_capacity(self.capacity))
    }
    
    /// Return a buffer to the pool for reuse
    pub async fn put(&self, mut buffer: BytesMut) {
        // Clear the buffer but keep capacity
        buffer.clear();
        
        // Only keep buffers up to a reasonable limit (avoid memory bloat)
        let mut buffers = self.buffers.lock().await;
        if buffers.len() < 10 {
            buffers.push(buffer);
        }
        // Otherwise, drop the buffer (let it be freed)
    }
}

/// Global buffer pool instance
lazy_static::lazy_static! {
    pub static ref BUFFER_POOL: BufferPool = BufferPool::new(512);
}
