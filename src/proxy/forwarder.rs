use crate::alerting::{send_alert, Alert, AlertSender};
use crate::config::Config;
use crate::events::{Direction, Event, EventKind, TransportEvent};
use crate::proxy::protocol::UnifiedPacket;
use crate::proxy::tls::{connect_tls, create_tls_connector, load_tls_client_config};
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use bytes::BytesMut;
use mqttbytes::v4::Packet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

// Type alias for lock-free read channel access (carries raw packet bytes — version-agnostic)
type ReadChannelType =
    Arc<ArcSwap<Option<Arc<tokio::sync::Mutex<mpsc::Receiver<Result<BytesMut, anyhow::Error>>>>>>>;

// Type alias for lock-free write sender access
type WriteSenderType = Arc<ArcSwap<Option<Arc<mpsc::Sender<BytesMut>>>>>;

// Optimized adaptive batch sizing helper (integer math, time-based)
fn calculate_adaptive_batch_size_optimized(
    channel_len: usize,
    time_since_last_flush_ms: u64,
    min: usize,
    max: usize,
    base: usize,
    timeout_ms: u64,
) -> usize {
    // Time-based adjustment: if we're close to timeout, increase batch size
    // If we just flushed, use smaller batches for lower latency
    let time_factor = if time_since_last_flush_ms == 0 {
        0u64 // Just flushed, use base size
    } else if time_since_last_flush_ms >= timeout_ms {
        100u64 // At or past timeout, maximize batch
    } else {
        // Scale from 0 to 100 based on time elapsed
        (time_since_last_flush_ms * 100) / timeout_ms
    };

    // Channel depth adjustment: if channel has many packets, increase batch size
    let channel_factor = if channel_len == 0 {
        0u64 // Empty channel, prefer smaller batches
    } else if channel_len >= base * 5 {
        100u64 // Channel is very full, maximize batch
    } else {
        // Scale from 0 to 100 based on channel depth
        ((channel_len * 100) / (base * 5)) as u64
    };

    // Combine factors (weight: 60% time, 40% channel)
    // This prioritizes time-based batching (more predictable)
    let combined_factor = ((time_factor * 60 + channel_factor * 40) / 100) as usize;

    // Calculate adaptive size using integer math
    // Scale from base to max based on combined factor (0-100)
    let size_range = max.saturating_sub(base);
    let adaptive_increase = (size_range * combined_factor) / 100;
    let adaptive_size = base + adaptive_increase;

    // Clamp to min/max bounds
    adaptive_size.max(min).min(max)
}

// Enum to support both TCP and TLS streams for backend
enum BackendStream {
    Tcp(TcpStream),
    TlsClient(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl tokio::io::AsyncRead for BackendStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            BackendStream::TlsClient(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf)
            }
        }
    }
}

impl tokio::io::AsyncWrite for BackendStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            BackendStream::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            BackendStream::TlsClient(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf)
            }
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            BackendStream::TlsClient(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            BackendStream::TlsClient(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx)
            }
        }
    }
}

/// Backend forwarder for connecting to MQTT brokers
///
/// Uses channel-based forwarding to eliminate mutex contention:
/// - Write operations send to channel (lock-free, cached sender)
/// - Dedicated I/O task handles writes (no lock contention)
/// - Read operations use channel (lock-free, dedicated read task)
///
/// Internal guard that aborts backend I/O tasks when the last handle drops.
struct ForwarderTaskGuard {
    read_task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    write_task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ForwarderTaskGuard {
    fn new() -> Self {
        Self {
            read_task: std::sync::Mutex::new(None),
            write_task: std::sync::Mutex::new(None),
        }
    }

    fn set_read_task(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut guard) = self.read_task.lock() {
            if let Some(old) = guard.replace(handle) {
                old.abort();
            }
        }
    }

    fn set_write_task(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut guard) = self.write_task.lock() {
            if let Some(old) = guard.replace(handle) {
                old.abort();
            }
        }
    }
}

impl Drop for ForwarderTaskGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.read_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
        if let Ok(mut guard) = self.write_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
    }
}

pub struct BackendForwarder {
    read_half: Arc<tokio::sync::Mutex<Option<tokio::io::ReadHalf<BackendStream>>>>, // For updates on reconnect (can be removed later)
    read_rx: ReadChannelType, // Lock-free access to read channel (mutex only for recv())
    tasks: Arc<ForwarderTaskGuard>,
    write_tx: WriteSenderType, // Lock-free atomic access to sender
    write_tx_mutex: Arc<tokio::sync::Mutex<Option<mpsc::Sender<BytesMut>>>>, // For updates on reconnect
    config: Arc<Config>,
    event_emitter: Option<Arc<dyn crate::events::EventEmitter>>,
    alert_sender: Option<Arc<AlertSender>>,
    connection_id: String,
    backends: Vec<String>,
    current_backend_idx: Arc<AtomicUsize>,
}

impl BackendForwarder {
    #[allow(dead_code)] // Public API method, may be used by external code
    pub async fn connect(config: Arc<Config>) -> Result<Self> {
        Self::connect_with_events(config, None, None, Arc::from("backend")).await
    }

    pub async fn connect_with_events(
        config: Arc<Config>,
        event_emitter: Option<Arc<dyn crate::events::EventEmitter>>,
        alert_sender: Option<Arc<AlertSender>>,
        connection_id: Arc<str>,
    ) -> Result<Self> {
        let mut backends = vec![format!("{}:{}", config.backend_host, config.backend_port)];
        backends.extend(config.backend_addresses.clone());

        let forwarder = Self {
            read_half: Arc::new(tokio::sync::Mutex::new(None)),
            read_rx: Arc::new(ArcSwap::from_pointee(None)),
            tasks: Arc::new(ForwarderTaskGuard::new()),
            write_tx: Arc::new(ArcSwap::from_pointee(None)),
            write_tx_mutex: Arc::new(tokio::sync::Mutex::new(None)),
            config: config.clone(),
            event_emitter: event_emitter.clone(),
            alert_sender: alert_sender.clone(),
            connection_id: (*connection_id).to_string(),
            backends,
            current_backend_idx: Arc::new(AtomicUsize::new(0)),
        };

        // Initial connection attempt (will create channel)
        forwarder.reconnect().await?;

        Ok(forwarder)
    }

    /// Reconnect to backend with exponential backoff and failover support
    async fn reconnect(&self) -> Result<()> {
        let num_backends = self.backends.len();
        let mut retry_count = 0;
        let mut backoff_ms = self.config.backend_reconnect_initial_backoff_ms;

        loop {
            let current_idx = self.current_backend_idx.load(Ordering::Relaxed) % num_backends;
            let addr = self.backends[current_idx].clone();

            // Parse host and port from the backend address string
            let (backend_host, backend_port) = match addr.rsplit_once(':') {
                Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(1883)),
                None => (addr.clone(), 1883),
            };
            info!(
                backend = %addr,
                attempt = retry_count + 1,
                tls = self.config.backend_tls_enabled,
                "Attempting to connect to backend broker"
            );

            // Emit reconnection attempt event
            if let Some(ref emitter) = self.event_emitter {
                let event = Event::new(
                    (*self.connection_id).to_string(),
                    Direction::Outbound,
                    EventKind::Transport(
                        TransportEvent::new("reconnect_attempt".to_string())
                            .with_error(format!("Attempt {}", retry_count + 1)),
                    ),
                );
                emitter.emit(event);
            }

            let stream_result: Result<BackendStream> = if self.config.backend_tls_enabled {
                let client_config = load_tls_client_config(
                    self.config.backend_tls_ca_path.as_deref(),
                    self.config.backend_tls_insecure,
                )?;
                let connector = create_tls_connector(client_config);
                connect_tls(&connector, &backend_host, backend_port)
                    .await
                    .map(|s| BackendStream::TlsClient(Box::new(s)))
            } else {
                TcpStream::connect(&addr)
                    .await
                    .map(BackendStream::Tcp)
                    .with_context(|| format!("Failed to connect to backend: {}", addr))
            };

            match stream_result {
                Ok(stream) => {
                    info!(backend = %addr, "Connected to backend broker");

                    // Split stream into read and write halves
                    let (read_half, write_half) = tokio::io::split(stream);

                    // Create channel for lock-free reads (bounded — backpressure if client is slow)
                    let (read_tx, read_rx) = mpsc::channel(256);

                    // Store read channel receiver (wrapped in mutex for recv(), but lock only held during async recv)
                    let read_rx_arc = Arc::new(tokio::sync::Mutex::new(read_rx));
                    self.read_rx.store(Arc::new(Some(read_rx_arc.clone())));

                    // Spawn dedicated I/O task for reads
                    // I/O task OWNS read_half - no lock needed for I/O operations!
                    let read_task = tokio::spawn(async move {
                        let mut read_half = read_half; // Owned, no lock needed!
                        let mut read_buffer = BytesMut::with_capacity(512); // Reuse buffer
                        const BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;
                        loop {
                            // Read complete packet (header + remaining length + body) as raw bytes.
                            // We do NOT parse here — the proxy is transparent and must forward bytes
                            // from broker→client regardless of MQTT version (4 or 5).
                            if read_buffer.capacity() > BUFFER_SHRINK_THRESHOLD {
                                read_buffer = BytesMut::with_capacity(512);
                            } else {
                                read_buffer.clear();
                            }
                            match Self::read_complete_packet_into(&mut read_half, &mut read_buffer)
                                .await
                            {
                                Ok(()) => {
                                    let raw = read_buffer.split();
                                    if read_tx.send(Ok(raw)).await.is_err() {
                                        // Receiver dropped, exit task
                                        debug!("Read channel receiver dropped, exiting read task");
                                        break;
                                    }
                                }
                                Err(e) => {
                                    // Send error and exit (reconnection will create new task)
                                    let _ = read_tx.send(Err(e)).await;
                                    break;
                                }
                            }
                        }
                    });

                    // Store read task handle (automatically aborts previous task if any)
                    self.tasks.set_read_task(read_task);

                    // Create channel for lock-free writes (bounded — backpressure if backend is slow)
                    let (write_tx, mut write_rx) = mpsc::channel(256);

                    // Store write channel sender (both in mutex for reconnect updates, and ArcSwap for fast access)
                    let write_tx_arc = Arc::new(write_tx.clone());
                    *self.write_tx_mutex.lock().await = Some(write_tx.clone());
                    self.write_tx.store(Arc::new(Some(write_tx_arc)));

                    // Spawn dedicated I/O task for writes with packet batching
                    // I/O task OWNS write_half - no lock needed for I/O operations!
                    let config_clone = self.config.clone();
                    let write_task = tokio::spawn(async move {
                        let mut write_half = write_half; // Owned, no lock needed!
                        let mut batch = Vec::with_capacity(config_clone.packet_batch_max);
                        let mut combine_buf = BytesMut::new(); // Reused across batch flushes
                        let mut batch_timeout = tokio::time::interval(Duration::from_millis(
                            config_clone.packet_batch_timeout_ms,
                        ));
                        batch_timeout
                            .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                        // Optimized adaptive batching state
                        let mut last_flush_time = std::time::Instant::now();
                        let mut cached_channel_len = 0;
                        let mut packets_since_recalc = 0;
                        const RECALC_INTERVAL: usize = 10; // Recalculate every 10 packets
                        let mut recalc_interval = tokio::time::interval(Duration::from_millis(10)); // Or every 10ms
                        recalc_interval
                            .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                        loop {
                            tokio::select! {
                                // Receive packet from channel
                                packet = write_rx.recv() => {
                                    match packet {
                                        Some(buf) => {
                                            batch.push(buf);
                                            packets_since_recalc += 1;

                                            // Calculate adaptive batch size if enabled
                                            let target_batch_size = if config_clone.packet_batch_adaptive {
                                                // Use cached channel length (updated periodically)
                                                let time_since_flush_ms = last_flush_time.elapsed().as_millis() as u64;
                                                calculate_adaptive_batch_size_optimized(
                                                    cached_channel_len,
                                                    time_since_flush_ms,
                                                    config_clone.packet_batch_min,
                                                    config_clone.packet_batch_max,
                                                    config_clone.packet_batch_base,
                                                    config_clone.packet_batch_timeout_ms,
                                                )
                                            } else {
                                                config_clone.packet_batch_base
                                            };

                                            // Flush batch if it's full
                                            if batch.len() >= target_batch_size {
                                                if let Err(e) = Self::write_batch(&mut write_half, &mut batch, &mut combine_buf).await {
                                                    warn!(error = %e, "Backend batch write failed in I/O task");
                                                    break;
                                                }
                                                // Reset state after flush
                                                last_flush_time = std::time::Instant::now();
                                                cached_channel_len = 0; // Will be recalculated
                                            }
                                        }
                                        None => {
                                            // Channel closed, flush remaining batch and exit
                                            if !batch.is_empty() {
                                                let _ = Self::write_batch(&mut write_half, &mut batch, &mut combine_buf).await;
                                            }
                                            debug!("Write channel closed, exiting I/O task");
                                            break;
                                        }
                                    }
                                }
                                // Flush batch on timeout
                                _ = batch_timeout.tick() => {
                                    if !batch.is_empty() {
                                        if let Err(e) = Self::write_batch(&mut write_half, &mut batch, &mut combine_buf).await {
                                            warn!(error = %e, "Backend batch write failed in I/O task");
                                            break;
                                        }
                                        // Reset state after flush
                                        last_flush_time = std::time::Instant::now();
                                        cached_channel_len = 0; // Will be recalculated
                                    }
                                }
                                // Periodic recalculation of channel length (every 10ms or 10 packets)
                                _ = recalc_interval.tick() => {
                                    if config_clone.packet_batch_adaptive {
                                        cached_channel_len = write_rx.len();
                                        packets_since_recalc = 0;
                                    }
                                }
                            }

                            // Recalculate channel length every N packets (if not using time-based)
                            if config_clone.packet_batch_adaptive
                                && packets_since_recalc >= RECALC_INTERVAL
                            {
                                cached_channel_len = write_rx.len();
                                packets_since_recalc = 0;
                            }
                        }
                    });

                    // Store write task handle (automatically aborts previous task if any)
                    self.tasks.set_write_task(write_task);

                    // Emit reconnection success event
                    if let Some(ref emitter) = self.event_emitter {
                        let event = Event::new(
                            (*self.connection_id).to_string(),
                            Direction::Outbound,
                            EventKind::Transport(TransportEvent::new("reconnected".to_string())),
                        );
                        emitter.emit(event);
                    }

                    return Ok(());
                }
                Err(e) => {
                    retry_count += 1;

                    if !self.config.backend_reconnect_enabled
                        || retry_count > self.config.backend_reconnect_max_retries
                    {
                        // If there are additional backends, fail over to the next one
                        if num_backends > 1 {
                            let old_backend = addr.clone();
                            let new_raw_idx =
                                self.current_backend_idx.fetch_add(1, Ordering::Relaxed) + 1;
                            let new_backend = self.backends[new_raw_idx % num_backends].clone();
                            warn!(
                                from = %old_backend,
                                to = %new_backend,
                                "Failing over to next backend"
                            );
                            retry_count = 0;
                            backoff_ms = self.config.backend_reconnect_initial_backoff_ms;
                            continue;
                        }

                        error!(
                            backend = %addr,
                            retries = retry_count,
                            error = %e,
                            hint = "Check --backend-host / --backend-port and TLS config (--backend-tls / --ca-cert)",
                            "Failed to connect to backend after {} attempts",
                            retry_count
                        );

                        // Emit reconnection failure event
                        if let Some(ref emitter) = self.event_emitter {
                            let event = Event::new(
                                (*self.connection_id).to_string(),
                                Direction::Outbound,
                                EventKind::Transport(
                                    TransportEvent::new("reconnect_failed".to_string()).with_error(
                                        format!("Failed after {} attempts: {}", retry_count, e),
                                    ),
                                ),
                            );
                            emitter.emit(event);
                        }

                        send_alert(
                            &self.alert_sender,
                            Alert::BrokerReconnectFailed {
                                error: format!("{}", e),
                                retries_exhausted: true,
                            },
                        );

                        return Err(e).with_context(|| {
                            format!(
                                "Failed to connect to backend after {} attempts: {} \
                                 (check --backend-host / --backend-port and TLS config)",
                                retry_count, addr
                            )
                        });
                    }

                    warn!(
                        backend = %addr,
                        attempt = retry_count,
                        max_retries = self.config.backend_reconnect_max_retries,
                        backoff_ms,
                        error = %e,
                        "Backend connection failed, retrying..."
                    );

                    // Exponential backoff with jitter
                    let jitter = fastrand::u64(0..backoff_ms / 4); // Add up to 25% jitter
                    sleep(Duration::from_millis(backoff_ms + jitter)).await;

                    // Exponential backoff: double the delay, capped at max
                    backoff_ms =
                        std::cmp::min(backoff_ms * 2, self.config.backend_reconnect_max_backoff_ms);
                }
            }
        }
    }

    /// Ensure connection is established, reconnect if needed
    async fn ensure_connected(&self) -> Result<()> {
        // Check if write channel exists (lock-free check via ArcSwap)
        let needs_reconnect = self.write_tx.load().is_none();

        if needs_reconnect {
            self.reconnect().await?;
        }
        Ok(())
    }

    /// Ensure connection for read operations
    async fn ensure_connected_for_read(&self) -> Result<()> {
        // Check if read channel exists (lock-free check via ArcSwap)
        let needs_reconnect = self.read_rx.load().is_none();

        if needs_reconnect {
            self.reconnect().await?;
        }
        Ok(())
    }

    /// Write a batch of packets efficiently (reduces syscall overhead)
    /// Uses writev-style approach: write all buffers in sequence without combining
    async fn write_batch(
        write_half: &mut tokio::io::WriteHalf<BackendStream>,
        batch: &mut Vec<BytesMut>,
        combine_buf: &mut BytesMut,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }

        if batch.len() == 1 {
            // Single packet — write directly, no copy needed
            let buf = batch.remove(0);
            write_half
                .write_all(&buf)
                .await
                .context("Failed to write packet to backend")?;
        } else {
            // Multiple packets — combine into one buffer for a single syscall.
            // Reuse the caller-owned buffer to avoid per-flush allocation.
            let total_size: usize = batch.iter().map(|b| b.len()).sum();
            combine_buf.clear();
            combine_buf.reserve(total_size);
            for buf in batch.drain(..) {
                combine_buf.extend_from_slice(&buf);
            }
            write_half
                .write_all(combine_buf)
                .await
                .context("Failed to write packet batch to backend")?;
        }

        Ok(())
    }

    /// Helper function to read a complete MQTT packet into existing buffer (reuses buffer)
    async fn read_complete_packet_into(
        read_half: &mut tokio::io::ReadHalf<BackendStream>,
        buf: &mut BytesMut,
    ) -> Result<()> {
        let mut header = [0u8; 1];

        // Read fixed header
        read_half
            .read_exact(&mut header)
            .await
            .context("Failed to read packet header from backend")?;
        buf.extend_from_slice(&header);

        // Read remaining length
        let mut multiplier = 1u32;
        let mut remaining_length = 0u32;

        loop {
            let mut byte = [0u8; 1];
            read_half
                .read_exact(&mut byte)
                .await
                .context("Failed to read remaining length byte")?;
            buf.extend_from_slice(&byte);
            remaining_length += (byte[0] as u32 & 0x7F) * multiplier;

            if byte[0] & 0x80 == 0 {
                break;
            }

            if multiplier >= 128 * 128 * 128 {
                return Err(anyhow::anyhow!("Invalid remaining length"));
            }
            multiplier *= 128;
        }

        // Cap packet size identically to the client reader to prevent OOM DoS
        // from a malicious or misbehaving broker claiming up to 256 MiB.
        const MAX_PACKET_BYTES: u32 = 10 * 1024 * 1024;
        const BODY_CHUNK_TIMEOUT: Duration = Duration::from_secs(30);
        if remaining_length > MAX_PACKET_BYTES {
            return Err(anyhow::anyhow!(
                "Backend packet too large: {} bytes (max {})",
                remaining_length,
                MAX_PACKET_BYTES
            ));
        }

        // Read remaining bytes incrementally in bounded chunks
        let mut remaining = remaining_length as usize;
        let mut chunk = [0u8; 16 * 1024];
        while remaining > 0 {
            let to_read = remaining.min(chunk.len());
            let n = tokio::time::timeout(BODY_CHUNK_TIMEOUT, read_half.read(&mut chunk[..to_read]))
                .await
                .map_err(|_| anyhow::anyhow!("Timed out reading packet body from backend"))?
                .context("Failed to read packet body from backend")?;
            if n == 0 {
                return Err(anyhow::anyhow!(
                    "Unexpected EOF reading packet body from backend"
                ));
            }
            buf.extend_from_slice(&chunk[..n]);
            remaining -= n;
        }

        Ok(())
    }

    /// Legacy method for compatibility (allocates new buffer)
    #[allow(dead_code)] // Internal method, may be used for future features
    async fn read_complete_packet(
        read_half: &mut tokio::io::ReadHalf<BackendStream>,
    ) -> Result<Packet> {
        let mut buf = BytesMut::with_capacity(512);
        Self::read_complete_packet_into(read_half, &mut buf).await?;
        let packet = mqttbytes::v4::read(&mut buf, crate::proxy::MAX_PACKET_SIZE)
            .map_err(|e| anyhow::anyhow!("Failed to parse packet from backend: {}", e))?;
        debug!(packet_type = ?packet, "Received and parsed packet from backend");
        Ok(packet)
    }

    pub async fn send_raw(&self, packet_buf: &BytesMut) -> Result<()> {
        self.ensure_connected().await?;

        // Lock-free send via channel! (ArcSwap provides atomic access, no mutex needed)
        let tx_opt_arc = self.write_tx.load();
        let tx = if let Some(arc_sender) = tx_opt_arc.as_ref().as_ref() {
            arc_sender.clone()
        } else {
            return Err(anyhow::anyhow!("Backend write channel not available"));
        };

        // Clone BytesMut (relatively cheap - clones Arc, not data)
        tx.send(packet_buf.clone())
            .await
            .map_err(|_| anyhow::anyhow!("Backend write channel closed"))?;

        debug!("Sent raw packet to backend (via channel, lock-free)");
        Ok(())
    }

    #[allow(dead_code)] // Public API method, may be used by external code
    pub async fn send_packet(&self, packet: &Packet) -> Result<()> {
        self.ensure_connected().await?;

        // Pre-allocate buffer to reduce allocations
        let mut buf = BytesMut::with_capacity(256);
        crate::proxy::write_packet(packet, &mut buf)
            .map_err(|e| anyhow::anyhow!("Failed to encode packet: {}", e))?;

        // Lock-free send via channel! (ArcSwap provides atomic access)
        let tx_opt_arc = self.write_tx.load();
        let tx = if let Some(arc_sender) = tx_opt_arc.as_ref().as_ref() {
            arc_sender.clone()
        } else {
            return Err(anyhow::anyhow!("Backend write channel not available"));
        };

        tx.send(buf)
            .await
            .map_err(|_| anyhow::anyhow!("Backend write channel closed"))?;

        debug!(packet_type = ?packet, "Sent packet to backend (via channel, lock-free)");
        Ok(())
    }

    /// Send a unified packet (supports both MQTT 3.1.1 and 5.0)
    #[allow(dead_code)] // Reserved for future packet-transformation features
    pub async fn send_unified_packet(&self, packet: &UnifiedPacket) -> Result<()> {
        self.ensure_connected().await?;

        // Encode packet (no lock needed!)
        let mut buf = BytesMut::with_capacity(256);
        crate::proxy::protocol::write_unified_packet(packet, &mut buf)
            .map_err(|e| anyhow::anyhow!("Failed to encode unified packet: {}", e))?;

        // Lock-free send via channel! (ArcSwap provides atomic access)
        let tx_opt_arc = self.write_tx.load();
        let tx = if let Some(arc_sender) = tx_opt_arc.as_ref().as_ref() {
            arc_sender.clone()
        } else {
            return Err(anyhow::anyhow!("Backend write channel not available"));
        };

        tx.send(buf)
            .await
            .map_err(|_| anyhow::anyhow!("Backend write channel closed"))?;

        // Note: Flush handling would need to be done in the I/O task
        // For now, we skip flush for most packets (TCP batching)
        debug!(packet_type = ?packet, "Sent unified packet to backend (via channel, lock-free)");
        Ok(())
    }

    /// Receive raw packet bytes from the backend broker.
    ///
    /// Returns the original wire bytes as sent by the broker, regardless of MQTT version.
    /// This is used for transparent broker→client forwarding without re-parsing/re-encoding.
    pub async fn receive_raw(&self) -> Result<BytesMut> {
        self.ensure_connected_for_read().await?;

        // Lock-free access to receiver (ArcSwap), but need mutex for recv() (held only during async recv)
        let read_rx_arc = self.read_rx.load();
        let read_rx_mutex = if let Some(rx_arc) = read_rx_arc.as_ref() {
            rx_arc.clone()
        } else {
            return Err(anyhow::anyhow!("Backend read channel not available"));
        };

        // Receive packet from read task (mutex held only during async recv())
        let mut rx_guard = read_rx_mutex.lock().await;
        match rx_guard.recv().await {
            Some(result) => {
                match result {
                    Ok(packet) => Ok(packet),
                    Err(e) => {
                        // Read task encountered an error, try to reconnect
                        if self.config.backend_reconnect_enabled {
                            warn!(error = %e, "Backend read task failed, attempting reconnect");
                            self.reconnect().await?;
                            // Retry receive after reconnection
                            let read_rx_arc = self.read_rx.load();
                            let read_rx_mutex = if let Some(rx_arc) = read_rx_arc.as_ref() {
                                rx_arc.clone()
                            } else {
                                return Err(anyhow::anyhow!(
                                    "Backend read channel not available after reconnect"
                                ));
                            };
                            let mut rx_guard = read_rx_mutex.lock().await;
                            match rx_guard.recv().await {
                                Some(result) => {
                                    result.context("Failed to receive packet after reconnect")
                                }
                                None => Err(anyhow::anyhow!(
                                    "Backend read channel closed after reconnect"
                                )),
                            }
                        } else {
                            Err(e).context("Backend read task failed")
                        }
                    }
                }
            }
            None => {
                // Channel closed, try to reconnect
                if self.config.backend_reconnect_enabled {
                    warn!("Backend read channel closed, attempting reconnect");
                    self.reconnect().await?;
                    let read_rx_arc = self.read_rx.load();
                    let read_rx_mutex = if let Some(rx_arc) = read_rx_arc.as_ref() {
                        rx_arc.clone()
                    } else {
                        return Err(anyhow::anyhow!(
                            "Backend read channel not available after reconnect"
                        ));
                    };
                    let mut rx_guard = read_rx_mutex.lock().await;
                    match rx_guard.recv().await {
                        Some(result) => result.context("Failed to receive packet after reconnect"),
                        None => Err(anyhow::anyhow!(
                            "Backend read channel closed after reconnect"
                        )),
                    }
                } else {
                    Err(anyhow::anyhow!("Backend read channel closed"))
                }
            }
        }
    }

    pub fn clone_handle(&self) -> Self {
        Self {
            read_half: self.read_half.clone(),
            read_rx: self.read_rx.clone(),
            tasks: self.tasks.clone(),
            write_tx: self.write_tx.clone(),
            write_tx_mutex: self.write_tx_mutex.clone(),
            config: self.config.clone(),
            event_emitter: self.event_emitter.clone(),
            alert_sender: self.alert_sender.clone(),
            connection_id: (*self.connection_id).to_string(),
            backends: self.backends.clone(),
            current_backend_idx: self.current_backend_idx.clone(),
        }
    }
}
