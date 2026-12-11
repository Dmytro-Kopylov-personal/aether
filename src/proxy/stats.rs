//! Connection statistics and observability

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::debug;

/// Connection statistics for observability
#[derive(Debug, Clone)]
pub struct ConnectionStats {
    #[allow(dead_code)] // Reserved for future connection tracking features
    pub connection_id: String,
    pub protocol_version: Option<u8>,
    #[allow(dead_code)] // Reserved for future connection duration tracking
    pub connected_at: Instant,
    pub packets_received: u64,
    pub packets_sent: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub errors: u64,
    pub latency_samples: Vec<Duration>,
}

impl ConnectionStats {
    pub fn new(connection_id: String) -> Self {
        Self {
            connection_id,
            protocol_version: None,
            connected_at: Instant::now(),
            packets_received: 0,
            packets_sent: 0,
            bytes_received: 0,
            bytes_sent: 0,
            errors: 0,
            latency_samples: Vec::new(),
        }
    }

    pub fn record_packet_received(&mut self, bytes: usize) {
        self.packets_received += 1;
        self.bytes_received += bytes as u64;
    }

    pub fn record_packet_sent(&mut self, bytes: usize) {
        self.packets_sent += 1;
        self.bytes_sent += bytes as u64;
    }

    pub fn record_error(&mut self) {
        self.errors += 1;
    }

    pub fn record_latency(&mut self, latency: Duration) {
        self.latency_samples.push(latency);
        // Keep only last 1000 samples to avoid unbounded growth
        if self.latency_samples.len() > 1000 {
            self.latency_samples.remove(0);
        }
    }

    pub fn set_protocol_version(&mut self, version: u8) {
        self.protocol_version = Some(version);
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub fn connection_duration(&self) -> Duration {
        self.connected_at.elapsed()
    }

    /// Calculate latency percentiles
    #[allow(dead_code)] // Public API for future monitoring features
    pub fn latency_p50(&self) -> Option<Duration> {
        self.percentile(0.5)
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub fn latency_p95(&self) -> Option<Duration> {
        self.percentile(0.95)
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub fn latency_p99(&self) -> Option<Duration> {
        self.percentile(0.99)
    }

    fn percentile(&self, p: f64) -> Option<Duration> {
        if self.latency_samples.is_empty() {
            return None;
        }

        let mut sorted = self.latency_samples.clone();
        sorted.sort();
        let index = ((sorted.len() as f64 - 1.0) * p) as usize;
        Some(sorted[index])
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub fn summary(&self) -> String {
        format!(
            "Connection {}: {} packets received ({} bytes), {} packets sent ({} bytes), {} errors, duration: {:?}",
            self.connection_id,
            self.packets_received,
            self.bytes_received,
            self.packets_sent,
            self.bytes_sent,
            self.errors,
            self.connection_duration()
        )
    }
}

/// Packet correlation tracker for request/response pairs
#[derive(Debug, Clone)]
pub struct PacketCorrelation {
    #[allow(dead_code)] // Reserved for future correlation tracking
    pub packet_id: Option<u16>,
    #[allow(dead_code)] // Reserved for future correlation tracking
    pub packet_type: String,
    #[allow(dead_code)] // Reserved for future correlation tracking
    pub sent_at: Instant,
    #[allow(dead_code)] // Reserved for future correlation tracking
    pub received_at: Option<Instant>,
    #[allow(dead_code)] // Reserved for future correlation tracking
    pub latency: Option<Duration>,
}

impl PacketCorrelation {
    #[allow(dead_code)] // Public API for future correlation tracking
    pub fn new(packet_type: String, packet_id: Option<u16>) -> Self {
        Self {
            packet_id,
            packet_type,
            sent_at: Instant::now(),
            received_at: None,
            latency: None,
        }
    }

    #[allow(dead_code)] // Public API for future correlation tracking
    pub fn complete(&mut self) {
        let received_at = Instant::now();
        self.received_at = Some(received_at);
        self.latency = Some(received_at.duration_since(self.sent_at));
    }
}

/// Statistics manager for tracking multiple connections
pub struct StatsManager {
    connections: Arc<Mutex<HashMap<String, Arc<Mutex<ConnectionStats>>>>>,
    correlations: Arc<Mutex<HashMap<String, Vec<PacketCorrelation>>>>,
}

impl StatsManager {
    pub fn new() -> Self {
        Self {
            connections: Arc::new(Mutex::new(HashMap::new())),
            correlations: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn get_or_create_stats(&self, connection_id: String) -> Arc<Mutex<ConnectionStats>> {
        let mut connections = self.connections.lock().await;
        connections
            .entry(connection_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(ConnectionStats::new(connection_id))))
            .clone()
    }

    pub async fn record_packet_received(&self, connection_id: &str, bytes: usize) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_packet_received(bytes);
    }

    pub async fn record_packet_sent(&self, connection_id: &str, bytes: usize) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_packet_sent(bytes);
    }

    pub async fn record_error(&self, connection_id: &str) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_error();
    }

    pub async fn record_latency(&self, connection_id: &str, latency: Duration) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_latency(latency);
    }

    pub async fn set_protocol_version(&self, connection_id: &str, version: u8) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.set_protocol_version(version);
    }

    /// Record a successfully sent packet and its latency in a single lock acquisition.
    /// Replaces separate `record_latency` + `record_packet_sent` calls (2 locks → 1 lock).
    pub async fn record_sent_with_latency(
        &self,
        connection_id: &str,
        bytes_sent: usize,
        latency: Duration,
    ) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_packet_sent(bytes_sent);
        stats.record_latency(latency);
    }

    #[allow(dead_code)] // Available for use when received bytes are already known to be an error
    pub async fn record_packet_received_error(&self, connection_id: &str, bytes_received: usize) {
        let stats = self.get_or_create_stats(connection_id.to_string()).await;
        let mut stats = stats.lock().await;
        stats.record_packet_received(bytes_received);
        stats.record_error();
    }

    #[allow(dead_code)] // Public API for future correlation tracking
    pub async fn track_correlation(&self, connection_id: &str, correlation: PacketCorrelation) {
        let mut correlations = self.correlations.lock().await;
        correlations
            .entry(connection_id.to_string())
            .or_insert_with(Vec::new)
            .push(correlation);

        // Keep only last 100 correlations per connection
        if let Some(corrs) = correlations.get_mut(connection_id) {
            if corrs.len() > 100 {
                corrs.remove(0);
            }
        }
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub async fn get_stats(&self, connection_id: &str) -> Option<ConnectionStats> {
        let connections = self.connections.lock().await;
        if let Some(stats_arc) = connections.get(connection_id) {
            // Lock the inner stats and clone
            // Stats access is infrequent and data is small, so this is acceptable
            let stats_guard = stats_arc.lock().await;
            Some(stats_guard.clone())
        } else {
            None
        }
    }

    #[allow(dead_code)] // Public API for future monitoring features
    pub async fn get_all_stats(&self) -> Vec<ConnectionStats> {
        // Collect all connection stats
        // Stats access is infrequent and data is small, so cloning is acceptable
        let connections = self.connections.lock().await;
        let mut result = Vec::new();
        for stats_arc in connections.values() {
            let stats_guard = stats_arc.lock().await;
            result.push(stats_guard.clone());
        }
        result
    }

    pub async fn remove_connection(&self, connection_id: &str) {
        let mut connections = self.connections.lock().await;
        connections.remove(connection_id);

        let mut correlations = self.correlations.lock().await;
        correlations.remove(connection_id);

        debug!(connection_id = %connection_id, "Removed connection statistics");
    }
}

impl Default for StatsManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percentile_empty() {
        let stats = ConnectionStats::new("test".to_string());
        assert_eq!(stats.percentile(0.5), None);
        assert_eq!(stats.latency_p50(), None);
        assert_eq!(stats.latency_p95(), None);
        assert_eq!(stats.latency_p99(), None);
    }

    #[test]
    fn test_percentile_single() {
        let mut stats = ConnectionStats::new("test".to_string());
        stats.record_latency(Duration::from_millis(5));

        assert_eq!(stats.latency_p50(), Some(Duration::from_millis(5)));
        assert_eq!(stats.latency_p95(), Some(Duration::from_millis(5)));
        assert_eq!(stats.latency_p99(), Some(Duration::from_millis(5)));
    }

    #[test]
    fn test_percentile_sorted() {
        let mut stats = ConnectionStats::new("test".to_string());
        for i in 1..=10 {
            stats.record_latency(Duration::from_millis(i));
        }

        // With 10 samples [1..10], p50 should be around index 4.5 → 5ms
        let p50 = stats.latency_p50().unwrap();
        assert!(p50.as_millis() >= 4 && p50.as_millis() <= 6);

        // p95 should be near the end, around 10ms
        let p95 = stats.latency_p95().unwrap();
        assert!(p95.as_millis() >= 9 && p95.as_millis() <= 10);
    }

    #[test]
    fn test_percentile_p100() {
        let mut stats = ConnectionStats::new("test".to_string());
        for i in 1..=10 {
            stats.record_latency(Duration::from_millis(i));
        }

        // p100 (1.0) should return max value (10ms)
        let p100 = stats.percentile(1.0).unwrap();
        assert_eq!(p100, Duration::from_millis(10));
    }

    #[test]
    fn test_latency_sample_bounded() {
        let mut stats = ConnectionStats::new("test".to_string());

        // Add 1500 samples
        for i in 0..1500 {
            stats.record_latency(Duration::from_millis((i % 1000) as u64));
        }

        // Should keep only last 1000
        assert_eq!(stats.latency_samples.len(), 1000);
    }

    #[test]
    fn test_record_packet_received() {
        let mut stats = ConnectionStats::new("test".to_string());
        stats.record_packet_received(100);
        stats.record_packet_received(50);

        assert_eq!(stats.packets_received, 2);
        assert_eq!(stats.bytes_received, 150);
    }

    #[test]
    fn test_record_packet_sent() {
        let mut stats = ConnectionStats::new("test".to_string());
        stats.record_packet_sent(200);
        stats.record_packet_sent(75);

        assert_eq!(stats.packets_sent, 2);
        assert_eq!(stats.bytes_sent, 275);
    }

    #[test]
    fn test_record_error() {
        let mut stats = ConnectionStats::new("test".to_string());
        stats.record_error();
        stats.record_error();
        stats.record_error();

        assert_eq!(stats.errors, 3);
    }

    #[test]
    fn test_protocol_version() {
        let mut stats = ConnectionStats::new("test".to_string());
        assert_eq!(stats.protocol_version, None);

        stats.set_protocol_version(42);
        assert_eq!(stats.protocol_version, Some(42));
    }

    #[test]
    fn test_connection_stats_initialization() {
        let stats = ConnectionStats::new("conn-1".to_string());
        assert_eq!(stats.connection_id, "conn-1");
        assert_eq!(stats.packets_received, 0);
        assert_eq!(stats.packets_sent, 0);
        assert_eq!(stats.bytes_received, 0);
        assert_eq!(stats.bytes_sent, 0);
        assert_eq!(stats.errors, 0);
        assert!(stats.latency_samples.is_empty());
    }
}
