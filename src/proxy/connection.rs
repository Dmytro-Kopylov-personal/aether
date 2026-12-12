use crate::alerting::AlertSender;
use crate::config::Config;
use crate::events::{ConnectionEvent, Direction, Event, EventEmitter, EventKind, MqttEvent};
use crate::proxy::forwarder::BackendForwarder;
use crate::proxy::protocol::{ProtocolVersion, UnifiedPacket};
use crate::proxy::stats::StatsManager;
use anyhow::{Context, Result};
use bytes::BytesMut;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, error, info, warn};

pub enum ClientStream {
    Tcp(TcpStream),
    TlsServer(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl tokio::io::AsyncRead for ClientStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            ClientStream::TlsServer(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf)
            }
        }
    }
}

impl tokio::io::AsyncWrite for ClientStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ClientStream::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            ClientStream::TlsServer(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf)
            }
        }
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            ClientStream::TlsServer(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            ClientStream::TlsServer(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx)
            }
        }
    }
}

pub struct ConnectionHandler {
    config: Arc<Config>,
    client_stream: ClientStream,
    client_addr: SocketAddr,
    event_emitter: Arc<dyn EventEmitter>,
    alert_sender: Option<Arc<AlertSender>>,
    stats_manager: Arc<StatsManager>,
    connection_id: Arc<str>,
    protocol_version: Option<ProtocolVersion>,
    schema_validator: Option<Arc<crate::validation::SchemaValidator>>,
}

impl ConnectionHandler {
    #[allow(dead_code)]
    pub fn new(
        config: Arc<Config>,
        client_stream: TcpStream,
        client_addr: SocketAddr,
        event_emitter: Arc<dyn EventEmitter>,
        alert_sender: Option<Arc<AlertSender>>,
        stats_manager: Arc<StatsManager>,
        schema_validator: Option<Arc<crate::validation::SchemaValidator>>,
    ) -> Self {
        Self::new_with_stream(
            config,
            ClientStream::Tcp(client_stream),
            client_addr,
            event_emitter,
            alert_sender,
            stats_manager,
            schema_validator,
        )
    }

    pub fn new_with_stream(
        config: Arc<Config>,
        client_stream: ClientStream,
        client_addr: SocketAddr,
        event_emitter: Arc<dyn EventEmitter>,
        alert_sender: Option<Arc<AlertSender>>,
        stats_manager: Arc<StatsManager>,
        schema_validator: Option<Arc<crate::validation::SchemaValidator>>,
    ) -> Self {
        let connection_id: Arc<str> = Arc::from(format!("{}", client_addr));
        event_emitter.emit(Event::new(
            connection_id.as_ref().to_string(),
            Direction::Inbound,
            EventKind::Connection(ConnectionEvent::new("connected".to_string())),
        ));
        Self {
            config,
            client_stream,
            client_addr,
            event_emitter,
            alert_sender,
            stats_manager,
            connection_id,
            protocol_version: None,
            schema_validator,
        }
    }

    fn is_publish_packet(header_byte: u8) -> bool {
        (header_byte & 0xF0) == 0x30
    }

    pub(crate) async fn read_packet_into(
        reader: &mut (impl AsyncReadExt + Unpin),
        buf: &mut BytesMut,
    ) -> Result<()> {
        let mut header = [0u8; 1];
        reader
            .read_exact(&mut header)
            .await
            .context("Failed to read packet header")?;
        buf.extend_from_slice(&header);

        let mut multiplier = 1u32;
        let mut remaining_length = 0u32;
        loop {
            let mut byte = [0u8; 1];
            reader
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

        // MQTT spec max is 268_435_455, but we cap at 10 MiB to prevent
        // memory-exhaustion DoS from a malicious client claiming a huge payload.
        const MAX_PACKET_BYTES: u32 = 10 * 1024 * 1024;
        const BODY_CHUNK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
        if remaining_length > MAX_PACKET_BYTES {
            return Err(anyhow::anyhow!(
                "Packet too large: {} bytes (max {})",
                remaining_length,
                MAX_PACKET_BYTES
            ));
        }

        // Read body incrementally in bounded chunks so a 5-byte header claiming
        // 10 MiB cannot pre-allocate 10 MiB before any body bytes arrive.
        let mut remaining = remaining_length as usize;
        let mut chunk = [0u8; 16 * 1024];
        while remaining > 0 {
            let to_read = remaining.min(chunk.len());
            let n = tokio::time::timeout(BODY_CHUNK_TIMEOUT, reader.read(&mut chunk[..to_read]))
                .await
                .map_err(|_| anyhow::anyhow!("Timed out reading packet body"))?
                .context("Failed to read packet body")?;
            if n == 0 {
                return Err(anyhow::anyhow!("Unexpected EOF while reading packet body"));
            }
            buf.extend_from_slice(&chunk[..n]);
            remaining -= n;
        }
        Ok(())
    }

    #[allow(dead_code)]
    async fn read_packet(reader: &mut (impl AsyncReadExt + Unpin)) -> Result<BytesMut> {
        let mut buf = BytesMut::with_capacity(512);
        Self::read_packet_into(reader, &mut buf).await?;
        Ok(buf)
    }

    pub async fn handle(self) -> Result<()> {
        let backend = BackendForwarder::connect_with_events(
            self.config.clone(),
            Some(self.event_emitter.clone()),
            self.alert_sender.clone(),
            self.connection_id.clone(),
        )
        .await?;
        let (mut client_read, mut client_write) = tokio::io::split(self.client_stream);

        let client_addr = self.client_addr;
        let backend_sender = backend.clone_handle();
        let backend_receiver = backend;
        let event_emitter = self.event_emitter.clone();
        let stats_manager = self.stats_manager.clone();
        let connection_id = self.connection_id.clone();
        let connection_id_for_stats = self.connection_id.clone();
        let mut protocol_version = self.protocol_version;
        let stats_enabled = !self.config.disable_stats;
        let config = self.config.clone();

        // Clone before move into client_to_backend task
        let event_emitter_backend = event_emitter.clone();
        let connection_id_event = connection_id.clone();
        let schema_validator_client = self.schema_validator.clone();

        let stats_manager_client = stats_manager.clone();
        let connection_id_client = connection_id.clone();
        let mut read_buffer = BytesMut::with_capacity(512);
        let mut parse_scratch = BytesMut::with_capacity(512);
        const BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;
        let mut client_to_backend = tokio::spawn(async move {
            loop {
                if read_buffer.capacity() > BUFFER_SHRINK_THRESHOLD {
                    read_buffer = BytesMut::with_capacity(512);
                } else {
                    read_buffer.clear();
                }
                if parse_scratch.capacity() > BUFFER_SHRINK_THRESHOLD {
                    parse_scratch = BytesMut::with_capacity(512);
                }
                let packet_buf =
                    match Self::read_packet_into(&mut client_read, &mut read_buffer).await {
                        Ok(()) => read_buffer.split(),
                        Err(e) => {
                            warn!(error = %e, "Failed to read packet from client");
                            break;
                        }
                    };

                if protocol_version.is_none() {
                    if let Some(version) = ProtocolVersion::detect_from_connect(&packet_buf) {
                        protocol_version = Some(version);
                        if stats_enabled {
                            stats_manager_client
                                .set_protocol_version(&connection_id_client, version.as_u8())
                                .await;
                        }
                        if config.enable_events {
                            // Extract client_id from CONNECT packet
                            let conn_client_id = UnifiedPacket::parse_with_scratch(
                                &packet_buf,
                                version,
                                &mut parse_scratch,
                            )
                            .ok()
                            .and_then(|p| p.client_id_ref().map(|s| s.to_string()));

                            let mut conn_event = ConnectionEvent::new("connected".to_string())
                                .with_protocol_version(version.as_u8());
                            if let Some(ref cid) = conn_client_id {
                                conn_event = conn_event.with_client_id(cid.clone());
                            }
                            event_emitter.emit(Event::new(
                                connection_id.as_ref().to_string(),
                                Direction::Inbound,
                                EventKind::Connection(conn_event),
                            ));
                        }
                    } else {
                        protocol_version = Some(ProtocolVersion::V311);
                        if stats_enabled {
                            stats_manager_client
                                .set_protocol_version(&connection_id_client, 4)
                                .await;
                        }
                    }
                }

                if stats_enabled {
                    stats_manager_client
                        .record_packet_received(&connection_id_client, packet_buf.len())
                        .await;
                }

                let is_publish = !packet_buf.is_empty() && Self::is_publish_packet(packet_buf[0]);
                if !is_publish {
                    let send_start = Instant::now();
                    if let Err(e) = backend_sender.send_raw(&packet_buf).await {
                        error!(error = %e, "Backend send error for passthrough packet");
                        if stats_enabled {
                            stats_manager_client
                                .record_error(&connection_id_client)
                                .await;
                        }
                        break;
                    }
                    if stats_enabled {
                        stats_manager_client
                            .record_sent_with_latency(
                                &connection_id_client,
                                packet_buf.len(),
                                send_start.elapsed(),
                            )
                            .await;
                    }
                    continue;
                }

                let protocol_version_val = match protocol_version {
                    Some(v) => v,
                    None => break,
                };
                let unified_packet = match UnifiedPacket::parse_with_scratch(
                    &packet_buf,
                    protocol_version_val,
                    &mut parse_scratch,
                ) {
                    Ok(packet) => packet,
                    Err(e) => {
                        debug!(error = %e, "Failed to parse packet, forwarding raw bytes");
                        let send_start = Instant::now();
                        if let Err(send_err) = backend_sender.send_raw(&packet_buf).await {
                            error!(error = %send_err, "Backend send error after parse failure");
                            if stats_enabled {
                                stats_manager_client
                                    .record_error(&connection_id_client)
                                    .await;
                            }
                            break;
                        }
                        if stats_enabled {
                            let latency = send_start.elapsed();
                            stats_manager_client
                                .record_sent_with_latency(
                                    &connection_id_client,
                                    packet_buf.len(),
                                    latency,
                                )
                                .await;
                        }
                        continue;
                    }
                };

                if config.enable_events {
                    let packet_type_str = unified_packet.packet_type_str();
                    let mut mqtt_event = MqttEvent::new(packet_type_str.to_string());
                    if let Some(topic) = unified_packet.topic() {
                        mqtt_event = mqtt_event.with_topic(topic);
                    }
                    if let Some(qos) = unified_packet.qos() {
                        mqtt_event = mqtt_event.with_qos(qos);
                    }
                    if let Some(len) = unified_packet.payload_len() {
                        mqtt_event = mqtt_event.with_payload_len(len);
                    }
                    if let Some(payload_bytes) = unified_packet.payload() {
                        if let Ok(utf8_str) = std::str::from_utf8(&payload_bytes) {
                            mqtt_event = mqtt_event.with_payload(utf8_str.to_string());
                        } else {
                            use base64::{engine::general_purpose, Engine as _};
                            mqtt_event = mqtt_event
                                .with_payload(general_purpose::STANDARD.encode(&payload_bytes));
                        }
                    }
                    // MQTT 5.0 properties
                    if let Some(props) = unified_packet.user_properties() {
                        mqtt_event = mqtt_event.with_user_properties(props);
                    }
                    if let Some(ct) = unified_packet.content_type() {
                        mqtt_event = mqtt_event.with_content_type(ct);
                    }
                    if let Some(rt) = unified_packet.response_topic() {
                        mqtt_event = mqtt_event.with_response_topic(rt);
                    }
                    if let Some(cd) = unified_packet.correlation_data() {
                        mqtt_event = mqtt_event.with_correlation_data(cd);
                    }
                    if let Some((rc, rs)) = unified_packet.reason_info() {
                        mqtt_event = mqtt_event.with_reason_code(rc);
                        if let Some(s) = rs {
                            mqtt_event = mqtt_event.with_reason_string(s);
                        }
                    }
                    let validation_topic = mqtt_event.topic.clone();
                    let validation_payload = mqtt_event.payload.clone();
                    event_emitter.emit(Event::new(
                        connection_id.as_ref().to_string(),
                        Direction::Inbound,
                        EventKind::Mqtt(mqtt_event),
                    ));
                    // Schema validation for PUBLISH
                    if let (Some(ref validator), Some(ref topic), Some(ref payload)) = (
                        &schema_validator_client,
                        &validation_topic,
                        &validation_payload,
                    ) {
                        if let Some(ve) = crate::validation::validate_event(
                            &Some(validator.clone()),
                            &connection_id,
                            Direction::Inbound,
                            topic,
                            payload,
                        ) {
                            event_emitter.emit(ve);
                        }
                    }
                }

                let send_start = Instant::now();
                if let Err(e) = backend_sender.send_raw(&packet_buf).await {
                    error!(error = %e, "Backend send error for PUBLISH");
                    if stats_enabled {
                        stats_manager_client
                            .record_error(&connection_id_client)
                            .await;
                    }
                    break;
                }
                if stats_enabled {
                    stats_manager_client
                        .record_sent_with_latency(
                            &connection_id_client,
                            packet_buf.len(),
                            send_start.elapsed(),
                        )
                        .await;
                }
                metrics::counter!("aether_messages_forwarded_total").increment(1);
            }
        });

        let stats_manager_backend = stats_manager.clone();
        let connection_id_backend = connection_id_for_stats.clone();
        let schema_validator_backend = self.schema_validator.clone();
        let enable_events_backend = self.config.enable_events;
        let mut backend_to_client = tokio::spawn(async move {
            loop {
                // Use raw receive: forward broker bytes verbatim (MQTT-version-agnostic, zero re-encode)
                match backend_receiver.receive_raw().await {
                    Ok(raw_packet) => {
                        // Parse to emit MQTT event for outbound PUBLISH packets only when capture is enabled
                        if enable_events_backend {
                            if let Ok((pkt, _ver)) = UnifiedPacket::parse_auto(&raw_packet) {
                                if pkt.is_publish() {
                                    if let Some(topic) = pkt.topic() {
                                        let mut mqtt_event =
                                            MqttEvent::new("PUBLISH".to_string()).with_topic(topic);
                                        if let Some(qos) = pkt.qos() {
                                            mqtt_event = mqtt_event.with_qos(qos);
                                        }
                                        let payload_bytes = pkt.payload();
                                        if let Some(pb) = payload_bytes {
                                            mqtt_event = mqtt_event.with_payload(
                                                String::from_utf8_lossy(&pb).to_string(),
                                            );
                                            mqtt_event = mqtt_event.with_payload_len(pb.len());
                                        } else if let Some(pl) = pkt.payload_len() {
                                            mqtt_event = mqtt_event.with_payload_len(pl);
                                        }
                                        if let Some(props) = pkt.user_properties() {
                                            mqtt_event = mqtt_event.with_user_properties(props);
                                        }
                                        if let Some(ct) = pkt.content_type() {
                                            mqtt_event = mqtt_event.with_content_type(ct);
                                        }
                                        if let Some(rt) = pkt.response_topic() {
                                            mqtt_event = mqtt_event.with_response_topic(rt);
                                        }
                                        if let Some(cd) = pkt.correlation_data() {
                                            mqtt_event = mqtt_event.with_correlation_data(cd);
                                        }
                                        let validation_topic_out = mqtt_event.topic.clone();
                                        let validation_payload_out = mqtt_event.payload.clone();
                                        event_emitter_backend.emit(Event::new(
                                            connection_id_event.to_string(),
                                            Direction::Outbound,
                                            EventKind::Mqtt(mqtt_event),
                                        ));
                                        // Schema validation for outbound PUBLISH
                                        if let (
                                            Some(ref validator),
                                            Some(ref topic),
                                            Some(ref payload),
                                        ) = (
                                            &schema_validator_backend,
                                            &validation_topic_out,
                                            &validation_payload_out,
                                        ) {
                                            if let Some(ve) = crate::validation::validate_event(
                                                &Some(validator.clone()),
                                                &connection_id_event,
                                                Direction::Outbound,
                                                topic,
                                                payload,
                                            ) {
                                                event_emitter_backend.emit(ve);
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        let write_start = Instant::now();
                        if let Err(e) = client_write.write_all(&raw_packet).await {
                            debug!(error = %e, "Client write error");
                            if stats_enabled {
                                stats_manager_backend
                                    .record_error(&connection_id_backend)
                                    .await;
                            }
                            break;
                        }
                        if stats_enabled {
                            let latency = write_start.elapsed();
                            stats_manager_backend
                                .record_latency(&connection_id_backend, latency)
                                .await;
                            stats_manager_backend
                                .record_packet_sent(&connection_id_backend, raw_packet.len())
                                .await;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "Backend receive error");
                        break;
                    }
                }
            }
        });

        tokio::select! {
            result = &mut client_to_backend => {
                backend_to_client.abort();
                if let Err(e) = result {
                    error!(error = %e, "Client->backend task error");
                }
            }
            result = &mut backend_to_client => {
                client_to_backend.abort();
                if let Err(e) = result {
                    error!(error = %e, "Backend->client task error");
                }
            }
        }

        info!(peer_addr = %client_addr, "Connection closed");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::protocol::{ProtocolVersion, UnifiedPacket};
    use mqttbytes::v4;

    #[test]
    fn test_publish_detection_identifies_publish() {
        for flags in 0u8..=0x0F {
            let byte = 0x30 | flags;
            assert!(
                ConnectionHandler::is_publish_packet(byte),
                "0x{byte:02X} should be PUBLISH"
            );
        }
    }

    #[test]
    fn test_publish_detection_rejects_non_publish() {
        for byte in [0x10u8, 0x20, 0x40, 0x82, 0x90, 0xC0, 0xE0] {
            assert!(
                !ConnectionHandler::is_publish_packet(byte),
                "0x{byte:02X} should NOT be PUBLISH"
            );
        }
    }

    fn make_publish_packet(topic: &str, payload: &[u8]) -> BytesMut {
        let p = v4::Publish::new(topic, mqttbytes::QoS::AtMostOnce, payload);
        let mut buf = BytesMut::new();
        p.write(&mut buf).expect("write failed");
        buf
    }

    #[test]
    fn test_payload_passthrough_v4() {
        let buf = make_publish_packet("sensors/temp", b"42.5");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V311).expect("parse failed");
        assert!(packet.is_publish());
        assert_eq!(packet.topic_ref(), Some("sensors/temp"));
        assert_eq!(packet.payload_ref(), Some(b"42.5".as_slice()));
    }

    #[test]
    fn test_payload_passthrough_empty_payload() {
        let buf = make_publish_packet("a/b", b"");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V311).expect("parse failed");
        assert!(packet.is_publish());
        assert_eq!(packet.topic_ref(), Some("a/b"));
        assert_eq!(packet.payload_ref(), Some(b"".as_slice()));
        assert_eq!(packet.payload_len(), Some(0));
    }

    #[test]
    fn test_topic_validation_non_publish_returns_none() {
        let pingreq_buf = {
            let mut buf = BytesMut::new();
            v4::PingReq.write(&mut buf).expect("write failed");
            buf
        };
        let packet =
            UnifiedPacket::parse(&pingreq_buf, ProtocolVersion::V311).expect("parse failed");
        assert!(!packet.is_publish());
        assert_eq!(packet.topic_ref(), None);
        assert_eq!(packet.payload_ref(), None);
    }

    #[test]
    fn test_topic_validation_publish_has_topic() {
        let buf = make_publish_packet("home/living-room/light", b"on");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V311).expect("parse failed");
        let topic = packet.topic_ref().expect("expected topic");
        assert!(!topic.is_empty());
        assert_eq!(topic, "home/living-room/light");
    }

    // ── proptest: read_packet_into with arbitrary bytes ──────────────────

    use std::{
        io::Cursor,
        pin::Pin,
        task::{Context, Poll},
    };

    /// Mock AsyncRead that feeds arbitrary bytes from a buffer, one byte at a time.
    struct MockReader {
        cursor: Cursor<Vec<u8>>,
    }

    impl MockReader {
        fn new(data: Vec<u8>) -> Self {
            Self {
                cursor: Cursor::new(data),
            }
        }
    }

    impl tokio::io::AsyncRead for MockReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let remaining = buf.remaining();
            let mut tmp = vec![0u8; remaining];
            match std::io::Read::read(&mut self.cursor, &mut tmp) {
                Ok(n) => {
                    buf.put_slice(&tmp[..n]);
                    Poll::Ready(Ok(()))
                }
                Err(e) => Poll::Ready(Err(e)),
            }
        }
    }

    proptest::proptest! {
        /// The read_packet_into function must never panic given arbitrary bytes.
        /// It should return Ok for well-formed input or Err for malformed — never panic.
        #[test]
        fn prop_read_packet_into_no_panic(data: Vec<u8>) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mut reader = MockReader::new(data);
                let mut buf = BytesMut::new();
                let _ = ConnectionHandler::read_packet_into(&mut reader, &mut buf).await;
            });
        }

        /// The is_publish_packet function must never panic for any byte value.
        #[test]
        fn prop_is_publish_packet_no_panic(byte: u8) {
            ConnectionHandler::is_publish_packet(byte);
        }
    }

    #[tokio::test]
    async fn test_read_packet_into_rejects_oversized_and_does_not_preallocate() {
        // 5-byte header claiming 10 MiB (10_485_760 = 0x80 0x80 0x80 0x05 in MQTT varint)
        // followed immediately by EOF: must fail without pre-allocating 10 MiB.
        let truncated_10mib = vec![0x30u8, 0x80, 0x80, 0x80, 0x05];
        let mut reader = MockReader::new(truncated_10mib);
        let mut buf = BytesMut::with_capacity(512);
        let err = ConnectionHandler::read_packet_into(&mut reader, &mut buf).await;
        assert!(err.is_err());
        assert!(
            buf.capacity() < 64 * 1024,
            "Buffer pre-allocated {} bytes on truncated 10 MiB header",
            buf.capacity()
        );

        // Claiming 16 MiB (exceeds 10 MiB cap): must be rejected immediately.
        let oversized_16mib = vec![0x30u8, 0x80, 0x80, 0x80, 0x08];
        let mut reader2 = MockReader::new(oversized_16mib);
        let mut buf2 = BytesMut::with_capacity(512);
        let err2 = ConnectionHandler::read_packet_into(&mut reader2, &mut buf2).await;
        assert!(err2.is_err());
        assert!(err2.unwrap_err().to_string().contains("Packet too large"));
    }
}
