//! MQTT protocol version detection and handling

use bytes::BytesMut;
use mqttbytes::v4;
use mqttbytes::v5;

/// MQTT protocol version
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolVersion {
    /// MQTT 3.1.1
    V311,
    /// MQTT 5.0
    V5,
}

/// Decode MQTT variable-length remaining_length field
///
/// The remaining_length field uses a variable-length encoding where:
/// - If byte & 0x80 == 0: this is the last byte, value = byte & 0x7F
/// - Otherwise: continue reading, accumulating (byte & 0x7F) * multiplier
/// - Maximum 4 bytes
///
/// Returns the decoded value and the position of the first byte after remaining_length,
/// or None if the buffer is malformed or too short.
fn decode_remaining_length(buf: &[u8], start: usize) -> Option<(u32, usize)> {
    let mut multiplier: u32 = 1;
    let mut value: u32 = 0;
    let mut pos = start;

    loop {
        if pos >= buf.len() {
            return None;
        }

        let byte = buf[pos] as u32;
        value += (byte & 0x7F) * multiplier;
        pos += 1;

        if byte & 0x80 == 0 {
            break;
        }

        if multiplier >= 128 * 128 * 128 {
            return None; // Malformed: more than 4 bytes
        }
        multiplier *= 128;
    }

    Some((value, pos))
}

impl ProtocolVersion {
    /// Detect protocol version from a raw CONNECT packet.
    pub fn detect_from_connect(packet_buf: &BytesMut) -> Option<Self> {
        if packet_buf.len() < 9 {
            return None;
        }

        if packet_buf.first().copied()? != 0x10 {
            return None;
        }

        let (_, variable_header_start) = decode_remaining_length(packet_buf, 1)?;
        let protocol_name_len_end = variable_header_start.checked_add(2)?;
        let protocol_name_start = protocol_name_len_end;

        if protocol_name_len_end > packet_buf.len() {
            return None;
        }

        let protocol_name_len = u16::from_be_bytes([
            packet_buf[variable_header_start],
            packet_buf[variable_header_start + 1],
        ]) as usize;
        let protocol_name_end = protocol_name_start.checked_add(protocol_name_len)?;
        let protocol_version_offset = protocol_name_end;

        if protocol_version_offset >= packet_buf.len() {
            return None;
        }

        if &packet_buf[protocol_name_start..protocol_name_end] != b"MQTT" {
            return None;
        }

        match packet_buf[protocol_version_offset] {
            4 => Some(ProtocolVersion::V311),
            5 => Some(ProtocolVersion::V5),
            _ => None,
        }
    }

    /// Get MQTT protocol level as encoded in CONNECT packets.
    pub fn as_u8(self) -> u8 {
        match self {
            ProtocolVersion::V311 => 4,
            ProtocolVersion::V5 => 5,
        }
    }
}

/// Unified MQTT packet (supports both 3.1.1 and 5.0)
#[derive(Debug, Clone)]
pub enum UnifiedPacket {
    /// MQTT 3.1.1 packet
    V4(v4::Packet),
    /// MQTT 5.0 packet
    V5(Box<v5::Packet>),
}

impl UnifiedPacket {
    /// Parse packet from buffer using specified protocol version
    ///
    /// Uses a scratch buffer to avoid cloning the original buffer.
    /// The scratch buffer can be reused across calls for better performance.
    #[allow(dead_code)] // Public API: used by downstream crates
    pub fn parse(
        packet_buf: &BytesMut,
        protocol_version: ProtocolVersion,
    ) -> Result<Self, mqttbytes::Error> {
        Self::parse_with_scratch(
            packet_buf,
            protocol_version,
            &mut BytesMut::with_capacity(packet_buf.len()),
        )
    }

    /// Parse packet using a provided scratch buffer (avoids allocation if buffer is reused)
    pub fn parse_with_scratch(
        packet_buf: &BytesMut,
        protocol_version: ProtocolVersion,
        scratch: &mut BytesMut,
    ) -> Result<Self, mqttbytes::Error> {
        // Clear and reuse scratch buffer
        scratch.clear();
        scratch.extend_from_slice(packet_buf);

        match protocol_version {
            ProtocolVersion::V311 => {
                let packet = v4::read(scratch, crate::proxy::MAX_PACKET_SIZE)?;
                Ok(UnifiedPacket::V4(packet))
            }
            ProtocolVersion::V5 => {
                let packet = v5::read(scratch, crate::proxy::MAX_PACKET_SIZE)?;
                Ok(UnifiedPacket::V5(Box::new(packet)))
            }
        }
    }

    /// Try to parse packet, auto-detecting version.
    #[allow(dead_code)] // Public API: used by downstream crates
    pub fn parse_auto(packet_buf: &BytesMut) -> Result<(Self, ProtocolVersion), mqttbytes::Error> {
        if matches!(packet_buf.first(), Some(0x10)) {
            if let Some(version) = ProtocolVersion::detect_from_connect(packet_buf) {
                let packet = Self::parse(packet_buf, version)?;
                return Ok((packet, version));
            }
        }

        if let Ok(packet) = {
            let mut buf = packet_buf.clone();
            v5::read(&mut buf, crate::proxy::MAX_PACKET_SIZE)
        } {
            return Ok((UnifiedPacket::V5(Box::new(packet)), ProtocolVersion::V5));
        }

        let mut buf = packet_buf.clone();
        let packet = v4::read(&mut buf, crate::proxy::MAX_PACKET_SIZE)?;
        Ok((UnifiedPacket::V4(packet), ProtocolVersion::V311))
    }

    /// Get packet type as string (allocates)
    #[allow(dead_code)] // Public API: used by downstream crates
    pub fn packet_type(&self) -> String {
        self.packet_type_str().to_string()
    }

    /// Get packet type as static string (zero-allocation)
    pub fn packet_type_str(&self) -> &'static str {
        match self {
            UnifiedPacket::V4(packet) => match packet {
                v4::Packet::Connect(_) => "CONNECT",
                v4::Packet::ConnAck(_) => "CONNACK",
                v4::Packet::Publish(_) => "PUBLISH",
                v4::Packet::PubAck(_) => "PUBACK",
                v4::Packet::PubRec(_) => "PUBREC",
                v4::Packet::PubRel(_) => "PUBREL",
                v4::Packet::PubComp(_) => "PUBCOMP",
                v4::Packet::Subscribe(_) => "SUBSCRIBE",
                v4::Packet::SubAck(_) => "SUBACK",
                v4::Packet::Unsubscribe(_) => "UNSUBSCRIBE",
                v4::Packet::UnsubAck(_) => "UNSUBACK",
                v4::Packet::PingReq => "PINGREQ",
                v4::Packet::PingResp => "PINGRESP",
                v4::Packet::Disconnect => "DISCONNECT",
            },
            UnifiedPacket::V5(packet) => match packet.as_ref() {
                v5::Packet::Connect(_) => "CONNECT",
                v5::Packet::ConnAck(_) => "CONNACK",
                v5::Packet::Publish(_) => "PUBLISH",
                v5::Packet::PubAck(_) => "PUBACK",
                v5::Packet::PubRec(_) => "PUBREC",
                v5::Packet::PubRel(_) => "PUBREL",
                v5::Packet::PubComp(_) => "PUBCOMP",
                v5::Packet::Subscribe(_) => "SUBSCRIBE",
                v5::Packet::SubAck(_) => "SUBACK",
                v5::Packet::Unsubscribe(_) => "UNSUBSCRIBE",
                v5::Packet::UnsubAck(_) => "UNSUBACK",
                v5::Packet::PingReq => "PINGREQ",
                v5::Packet::PingResp => "PINGRESP",
                v5::Packet::Disconnect(_) => "DISCONNECT",
            },
        }
    }

    /// Check if this is a PUBLISH packet
    #[allow(dead_code)]
    pub fn is_publish(&self) -> bool {
        match self {
            UnifiedPacket::V4(v4::Packet::Publish(_)) => true,
            UnifiedPacket::V5(p) => matches!(p.as_ref(), v5::Packet::Publish(_)),
            _ => false,
        }
    }

    /// Get topic if this is a PUBLISH packet (borrows from parsed packet — zero allocation)
    pub fn topic_ref(&self) -> Option<&str> {
        match self {
            UnifiedPacket::V4(v4::Packet::Publish(p)) => Some(&p.topic),
            UnifiedPacket::V5(p) => {
                if let v5::Packet::Publish(publish) = p.as_ref() {
                    Some(&publish.topic)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Get topic if this is a PUBLISH packet (owned clone — use topic_ref() on hot paths)
    pub fn topic(&self) -> Option<String> {
        self.topic_ref().map(|s| s.to_owned())
    }

    /// Get QoS if this is a PUBLISH packet
    pub fn qos(&self) -> Option<u8> {
        match self {
            UnifiedPacket::V4(v4::Packet::Publish(p)) => Some(p.qos as u8),
            UnifiedPacket::V5(p) => {
                if let v5::Packet::Publish(publish) = p.as_ref() {
                    Some(publish.qos as u8)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Get payload if this is a PUBLISH packet (borrows from parsed packet — zero allocation)
    pub fn payload_ref(&self) -> Option<&[u8]> {
        match self {
            UnifiedPacket::V4(v4::Packet::Publish(p)) => Some(&p.payload),
            UnifiedPacket::V5(p) => {
                if let v5::Packet::Publish(publish) = p.as_ref() {
                    Some(&publish.payload)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Get payload if this is a PUBLISH packet (owned clone — use payload_ref() on hot paths)
    pub fn payload(&self) -> Option<bytes::Bytes> {
        match self {
            UnifiedPacket::V4(v4::Packet::Publish(p)) => Some(p.payload.clone()),
            UnifiedPacket::V5(p) => {
                if let v5::Packet::Publish(publish) = p.as_ref() {
                    Some(publish.payload.clone())
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Get payload length if this is a PUBLISH packet
    pub fn payload_len(&self) -> Option<usize> {
        self.payload_ref().map(|p| p.len())
    }

    /// Get client_id if this is a CONNECT packet (borrows — zero allocation)
    pub fn client_id_ref(&self) -> Option<&str> {
        match self {
            UnifiedPacket::V4(v4::Packet::Connect(c)) => Some(&c.client_id),
            UnifiedPacket::V5(p) => {
                if let v5::Packet::Connect(c) = p.as_ref() {
                    Some(&c.client_id)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Extract MQTT 5.0 user properties (key-value pairs)
    pub fn user_properties(&self) -> Option<Vec<(String, String)>> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::Publish(pub_) => pub_.properties.as_ref().map(|props| {
                    if props.user_properties.is_empty() {
                        None
                    } else {
                        Some(props.user_properties.clone())
                    }
                })?,
                v5::Packet::Connect(c) => c.properties.as_ref().and_then(|props| {
                    if props.user_properties.is_empty() {
                        None
                    } else {
                        Some(props.user_properties.clone())
                    }
                }),
                _ => None,
            },
            _ => None,
        }
    }

    /// Extract MQTT 5.0 content type
    pub fn content_type(&self) -> Option<String> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::Publish(pub_) => pub_
                    .properties
                    .as_ref()
                    .and_then(|p| p.content_type.clone()),
                _ => None,
            },
            _ => None,
        }
    }

    /// Extract MQTT 5.0 response topic
    pub fn response_topic(&self) -> Option<String> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::Publish(pub_) => pub_
                    .properties
                    .as_ref()
                    .and_then(|p| p.response_topic.clone()),
                _ => None,
            },
            _ => None,
        }
    }

    /// Extract MQTT 5.0 correlation data (base64 encoded)
    pub fn correlation_data(&self) -> Option<String> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::Publish(pub_) => pub_.properties.as_ref().and_then(|p| {
                    p.correlation_data.as_ref().map(|b| {
                        use base64::{engine::general_purpose, Engine as _};
                        general_purpose::STANDARD.encode(b.as_ref())
                    })
                }),
                _ => None,
            },
            _ => None,
        }
    }

    /// Extract MQTT 5.0 payload format indicator (0 = binary, 1 = UTF-8)
    #[allow(dead_code)]
    pub fn payload_format_indicator(&self) -> Option<u8> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::Publish(pub_) => pub_
                    .properties
                    .as_ref()
                    .and_then(|p| p.payload_format_indicator),
                _ => None,
            },
            _ => None,
        }
    }

    /// Extract MQTT 5.0 reason code and/or reason string
    pub fn reason_info(&self) -> Option<(u8, Option<String>)> {
        match self {
            UnifiedPacket::V5(p) => match p.as_ref() {
                v5::Packet::ConnAck(ca) => ca
                    .properties
                    .as_ref()
                    .and_then(|p| p.reason_string.clone())
                    .map(|rs| (ca.code as u8, Some(rs)))
                    .or(Some((ca.code as u8, None))),
                v5::Packet::Disconnect(d) => d
                    .properties
                    .as_ref()
                    .and_then(|p| p.reason_string.clone())
                    .map(|rs| (d.reason_code as u8, Some(rs)))
                    .or(Some((d.reason_code as u8, None))),
                v5::Packet::SubAck(sa) => {
                    let first_nonzero = sa
                        .return_codes
                        .iter()
                        .find(|rc| **rc as u8 != 0)
                        .map(|rc| *rc as u8)
                        .unwrap_or(0);
                    sa.properties
                        .as_ref()
                        .and_then(|p| p.reason_string.clone())
                        .map(|rs| (first_nonzero, Some(rs)))
                        .or(Some((first_nonzero, None)))
                }
                v5::Packet::PubAck(pa) => pa
                    .properties
                    .as_ref()
                    .and_then(|p| p.reason_string.clone())
                    .map(|rs| (pa.reason as u8, Some(rs)))
                    .or(Some((pa.reason as u8, None))),
                v5::Packet::PubRec(pr) => pr
                    .properties
                    .as_ref()
                    .and_then(|p| p.reason_string.clone())
                    .map(|rs| (pr.reason as u8, Some(rs)))
                    .or(Some((pr.reason as u8, None))),
                _ => None,
            },
            _ => None,
        }
    }
}

/// Write unified packet to buffer (reserved for future packet-transformation features)
#[allow(dead_code)]
pub fn write_unified_packet(
    packet: &UnifiedPacket,
    buf: &mut BytesMut,
) -> Result<usize, mqttbytes::Error> {
    match packet {
        UnifiedPacket::V4(p) => {
            crate::proxy::write_packet(p, buf)?;
            Ok(buf.len())
        }
        UnifiedPacket::V5(p) => {
            // For MQTT 5.0, we need to write each packet type
            match p.as_ref() {
                v5::Packet::Connect(connect) => {
                    connect.write(buf)?;
                }
                v5::Packet::ConnAck(connack) => {
                    connack.write(buf)?;
                }
                v5::Packet::Publish(publish) => {
                    publish.write(buf)?;
                }
                v5::Packet::PubAck(puback) => {
                    puback.write(buf)?;
                }
                v5::Packet::PubRec(pubrec) => {
                    pubrec.write(buf)?;
                }
                v5::Packet::PubRel(pubrel) => {
                    pubrel.write(buf)?;
                }
                v5::Packet::PubComp(pubcomp) => {
                    pubcomp.write(buf)?;
                }
                v5::Packet::Subscribe(subscribe) => {
                    subscribe.write(buf)?;
                }
                v5::Packet::SubAck(suback) => {
                    suback.write(buf)?;
                }
                v5::Packet::Unsubscribe(unsubscribe) => {
                    unsubscribe.write(buf)?;
                }
                v5::Packet::UnsubAck(unsuback) => {
                    unsuback.write(buf)?;
                }
                v5::Packet::PingReq => {
                    v5::PingReq.write(buf)?;
                }
                v5::Packet::PingResp => {
                    v5::PingResp.write(buf)?;
                }
                v5::Packet::Disconnect(disconnect) => {
                    disconnect.write(buf)?;
                } // v5::Packet::Auth(auth) => {
                  //     auth.write(buf)?;
                  // }
            }
            Ok(buf.len())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_remaining_length_single_byte() {
        // Single byte remaining_length (value = 50, no high bit set)
        let buf = vec![0x10, 50, 0x00];
        let (value, pos) = decode_remaining_length(&buf, 1).expect("should decode");
        assert_eq!(value, 50);
        assert_eq!(pos, 2); // Should point to the byte after remaining_length
    }

    #[test]
    fn test_decode_remaining_length_two_bytes() {
        // Two byte remaining_length
        // 128 in MQTT encoding: 0x80 0x01 (0x80 means "continue", 0x01 with multiplier 128 = 128)
        let buf = vec![0x10, 0x80, 0x01, 0x00];
        let (value, pos) = decode_remaining_length(&buf, 1).expect("should decode");
        assert_eq!(value, 128);
        assert_eq!(pos, 3); // Should point after both remaining_length bytes
    }

    #[test]
    fn test_detect_from_connect_small_packet() {
        // Construct a minimal MQTT 3.1.1 CONNECT packet with 1-byte remaining_length
        let mut packet = BytesMut::new();
        packet.extend_from_slice(&[0x10]); // CONNECT packet type + flags
        packet.extend_from_slice(&[16]); // Remaining length (small packet, 1 byte)
                                         // Variable header:
        packet.extend_from_slice(&[0x00]); // Protocol name length MSB
        packet.extend_from_slice(&[0x04]); // Protocol name length LSB = 4
        packet.extend_from_slice(b"MQTT"); // Protocol name
        packet.extend_from_slice(&[0x04]); // Protocol level = 4 (MQTT 3.1.1)
                                           // ... rest of CONNECT packet (not needed for version detection)
        packet.extend_from_slice(&[0x00; 10]); // Padding

        let detected = ProtocolVersion::detect_from_connect(&packet);
        assert_eq!(detected, Some(ProtocolVersion::V311));
    }

    #[test]
    fn test_detect_from_connect_large_packet_two_byte_remaining_length() {
        // Construct a MQTT 5.0 CONNECT packet with 2-byte remaining_length
        let mut packet = BytesMut::new();
        packet.extend_from_slice(&[0x10]); // CONNECT packet type + flags
                                           // Remaining length = 200 in MQTT encoding (needs 2 bytes)
                                           // 200 = 0x80 (continue, contributes 0) + 0x01 (contributes 128) = sum to 200 in variable encoding
                                           // Encoding: 200 & 0x7F = 72 with high bit set = 0xC8, then 200 >> 7 = 1 = 0x01
        packet.extend_from_slice(&[0xC8]); // 200 & 0x7F | 0x80 = 0x48 | 0x80 = 0xC8
        packet.extend_from_slice(&[0x01]); // (200 >> 7) = 1, no high bit
                                           // Variable header:
        packet.extend_from_slice(&[0x00]); // Protocol name length MSB
        packet.extend_from_slice(&[0x04]); // Protocol name length LSB = 4
        packet.extend_from_slice(b"MQTT"); // Protocol name
        packet.extend_from_slice(&[0x05]); // Protocol version = 5 (MQTT 5.0)
                                           // ... rest of CONNECT packet
        packet.extend_from_slice(&[0x00; 180]); // Padding to make packet large enough

        let detected = ProtocolVersion::detect_from_connect(&packet);
        assert_eq!(detected, Some(ProtocolVersion::V5));
    }

    #[test]
    fn test_decode_remaining_length_max_value() {
        // 268,435,455 = max MQTT remaining_length value (4 bytes)
        // Encoding: 0xFF 0xFF 0xFF 0x7F
        let buf = vec![0x10, 0xFF, 0xFF, 0xFF, 0x7F, 0x00];
        let (value, pos) = decode_remaining_length(&buf, 1).expect("should decode");
        assert_eq!(value, 268_435_455);
        assert_eq!(pos, 5);
    }

    #[test]
    fn test_decode_remaining_length_malformed_too_long() {
        // Attempting to decode more than 4 bytes should fail
        let buf = vec![0x10, 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x00];
        let result = decode_remaining_length(&buf, 1);
        assert!(result.is_none(), "should reject remaining_length > 4 bytes");
    }

    #[test]
    fn test_decode_remaining_length_overflow_regression() {
        // Regression: 5 continuation bytes (0xFF each) caused multiplier overflow
        // before the fix moved the guard check before multiplication and changed > to >=.
        let buf = vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
        let result = decode_remaining_length(&buf, 0);
        assert!(result.is_none(), "5 continuation bytes must not overflow");
    }

    #[test]
    fn test_decode_remaining_length_exactly_four_continuation_bytes_rejected() {
        // 4 continuation bytes (all 0xFF) — the 4th still has high bit set,
        // meaning a 5th byte is needed, which violates MQTT's 4-byte max.
        let buf = vec![0xFF, 0xFF, 0xFF, 0xFF];
        let result = decode_remaining_length(&buf, 0);
        assert!(
            result.is_none(),
            "4 continuation bytes all with high bit set is invalid"
        );
    }

    #[test]
    fn test_decode_remaining_length_max_4byte_value_accepted() {
        // Maximum valid 4-byte encoding: 0xFF 0xFF 0xFF 0x7F = 268,435,455
        let buf = vec![0xFF, 0xFF, 0xFF, 0x7F, 0x00];
        let (value, pos) =
            decode_remaining_length(&buf, 0).expect("should decode max 4-byte value");
        assert_eq!(value, 268_435_455);
        assert_eq!(pos, 4);
    }

    #[test]
    fn test_decode_remaining_length_insufficient_data() {
        // Buffer ends before remaining_length is complete
        let buf = vec![0x10, 0x80];
        let result = decode_remaining_length(&buf, 1);
        assert!(result.is_none(), "should fail when buffer is too short");
    }

    #[test]
    fn test_detect_from_connect_rejects_non_connect() {
        let packet = BytesMut::from(&b"\x30\x00"[..]);
        assert_eq!(ProtocolVersion::detect_from_connect(&packet), None);
    }

    #[test]
    fn test_parse_auto_uses_connect_protocol_level() {
        let connect = v4::Connect::new("auto-detect-v4");
        let mut buf = BytesMut::new();
        crate::proxy::write_packet(&v4::Packet::Connect(connect), &mut buf).expect("write failed");

        let (packet, version) = UnifiedPacket::parse_auto(&buf).expect("parse failed");
        assert_eq!(version, ProtocolVersion::V311);
        assert!(matches!(packet, UnifiedPacket::V4(v4::Packet::Connect(_))));
    }

    // ── MQTT 5.0 property extraction tests ──────────────────────────────

    fn make_v5_publish(topic: &str, payload: &[u8]) -> mqttbytes::v5::Publish {
        mqttbytes::v5::Publish {
            dup: false,
            qos: mqttbytes::QoS::AtMostOnce,
            retain: false,
            topic: topic.to_string(),
            pkid: 0,
            properties: None,
            payload: bytes::Bytes::from(payload.to_vec()),
        }
    }

    #[test]
    fn test_v4_packet_returns_none_for_all_v5_properties() {
        let v4_pub = v4::Publish::new("test/topic", mqttbytes::QoS::AtMostOnce, b"hello");
        let mut buf = BytesMut::new();
        v4_pub.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V311).expect("parse failed");

        assert_eq!(packet.user_properties(), None);
        assert_eq!(packet.content_type(), None);
        assert_eq!(packet.response_topic(), None);
        assert_eq!(packet.correlation_data(), None);
        assert_eq!(packet.reason_info(), None);
    }

    #[test]
    fn test_v5_publish_with_user_properties() {
        let mut publish = make_v5_publish("sensors/temp", b"42.5");
        publish.properties = Some(mqttbytes::v5::PublishProperties {
            user_properties: vec![("unit".to_string(), "celsius".to_string())],
            payload_format_indicator: None,
            message_expiry_interval: None,
            topic_alias: None,
            response_topic: None,
            correlation_data: None,
            subscription_identifiers: vec![],
            content_type: None,
        });

        let mut buf = BytesMut::new();
        publish.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let props = packet
            .user_properties()
            .expect("should have user properties");
        assert_eq!(props.len(), 1);
        assert_eq!(props[0].0, "unit");
        assert_eq!(props[0].1, "celsius");
    }

    #[test]
    fn test_v5_publish_with_content_type_and_response_topic() {
        let mut publish = make_v5_publish("events/alert", b"{\"msg\":\"test\"}");
        publish.properties = Some(mqttbytes::v5::PublishProperties {
            content_type: Some("application/json".to_string()),
            response_topic: Some("events/alert/reply".to_string()),
            payload_format_indicator: Some(1), // UTF-8
            user_properties: vec![],
            message_expiry_interval: None,
            topic_alias: None,
            correlation_data: None,
            subscription_identifiers: vec![],
        });

        let mut buf = BytesMut::new();
        publish.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        assert_eq!(packet.content_type().as_deref(), Some("application/json"));
        assert_eq!(
            packet.response_topic().as_deref(),
            Some("events/alert/reply")
        );
        assert_eq!(packet.payload_format_indicator(), Some(1));
        assert_eq!(packet.user_properties(), None); // empty vec → None
    }

    #[test]
    fn test_v5_publish_with_correlation_data() {
        let mut publish = make_v5_publish("cmd/run", b"start");
        let corr_id = vec![0x01, 0x02, 0x03, 0x04];
        publish.properties = Some(mqttbytes::v5::PublishProperties {
            correlation_data: Some(bytes::Bytes::from(corr_id.clone())),
            user_properties: vec![],
            payload_format_indicator: None,
            message_expiry_interval: None,
            topic_alias: None,
            response_topic: None,
            subscription_identifiers: vec![],
            content_type: None,
        });

        let mut buf = BytesMut::new();
        publish.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let encoded = packet
            .correlation_data()
            .expect("should have correlation data");
        // Base64 of [1,2,3,4] = "AQIDBA=="
        assert_eq!(encoded, "AQIDBA==");
    }

    #[test]
    fn test_v5_connack_reason_info_with_string() {
        let connack = mqttbytes::v5::ConnAck {
            code: mqttbytes::v5::ConnectReturnCode::Success,
            session_present: false,
            properties: Some(mqttbytes::v5::ConnAckProperties {
                reason_string: Some("Welcome!".to_string()),
                ..mqttbytes::v5::ConnAckProperties::new()
            }),
        };
        let mut buf = BytesMut::new();
        connack.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let (code, reason) = packet.reason_info().expect("should have reason info");
        assert_eq!(code, 0); // Success
        assert_eq!(reason.as_deref(), Some("Welcome!"));
    }

    #[test]
    fn test_v5_connack_reason_info_without_string() {
        let connack = mqttbytes::v5::ConnAck {
            code: mqttbytes::v5::ConnectReturnCode::Success,
            session_present: false,
            properties: Some(mqttbytes::v5::ConnAckProperties::new()),
        };
        let mut buf = BytesMut::new();
        connack.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let (code, reason) = packet.reason_info().expect("should have reason info");
        assert_eq!(code, 0);
        assert_eq!(reason, None);
    }

    #[test]
    fn test_v5_suback_reason_info_first_nonzero() {
        use mqttbytes::v5::SubscribeReasonCode;
        let suback = mqttbytes::v5::SubAck {
            pkid: 1,
            return_codes: vec![
                SubscribeReasonCode::QoS0,
                SubscribeReasonCode::Unspecified,
                SubscribeReasonCode::QoS1,
            ],
            properties: None,
        };
        let mut buf = BytesMut::new();
        suback.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let (code, reason) = packet.reason_info().expect("should have reason info");
        assert_ne!(code, 0, "should return first non-zero reason code");
        assert_eq!(reason, None);
    }

    #[test]
    fn test_v5_puback_reason_info() {
        let puback = mqttbytes::v5::PubAck {
            pkid: 42,
            reason: mqttbytes::v5::PubAckReason::NoMatchingSubscribers,
            properties: None,
        };
        let mut buf = BytesMut::new();
        puback.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        let (code, _reason) = packet.reason_info().expect("should have reason info");
        assert_eq!(code, 0x10); // NoMatchingSubscribers
    }

    #[test]
    fn test_v5_publish_empty_properties_returns_none() {
        let publish = make_v5_publish("topic", b"data"); // properties = None
        let mut buf = BytesMut::new();
        publish.write(&mut buf).expect("write failed");
        let packet = UnifiedPacket::parse(&buf, ProtocolVersion::V5).expect("parse failed");

        assert_eq!(packet.content_type(), None);
        assert_eq!(packet.response_topic(), None);
        assert_eq!(packet.correlation_data(), None);
        assert_eq!(packet.user_properties(), None);
    }
}
