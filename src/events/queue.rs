//! Event queue for buffering events.

use crate::events::Event;
use tokio::sync::mpsc;

pub struct EventQueue {
    receiver: mpsc::Receiver<Event>,
}

impl EventQueue {
    pub fn new(receiver: mpsc::Receiver<Event>) -> Self {
        Self { receiver }
    }

    pub async fn next(&mut self) -> Option<Event> {
        self.receiver.recv().await
    }
}
