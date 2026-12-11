//! Event emitter trait and implementations

use crate::events::Event;

/// Trait for emitting events
pub trait EventEmitter: Send + Sync {
    /// Emit an event
    fn emit(&self, event: Event);
}

/// No-op event emitter (for when events are disabled)
pub struct NoOpEventEmitter;

impl EventEmitter for NoOpEventEmitter {
    fn emit(&self, _event: Event) {
        // No-op: silently drop events
    }
}
