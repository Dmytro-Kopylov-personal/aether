use crate::events::{Event, EventEmitter};
use arc_swap::ArcSwap;
use std::sync::Arc;

/// Decorator that injects the active recording session ID into every event.
/// Uses a lock-free `ArcSwap<Option<i64>>` so the hot path adds only a single
/// atomic load (~1 ns on arm64 / x86_64).
pub struct SessionAwareEmitter {
    inner: Arc<dyn EventEmitter>,
    active_session_id: Arc<ArcSwap<Option<i64>>>,
}

impl SessionAwareEmitter {
    pub fn new(inner: Arc<dyn EventEmitter>, active_session_id: Arc<ArcSwap<Option<i64>>>) -> Self {
        Self {
            inner,
            active_session_id,
        }
    }
}

impl EventEmitter for SessionAwareEmitter {
    fn emit(&self, mut event: Event) {
        event.session_id = **self.active_session_id.load();
        self.inner.emit(event);
    }
}
