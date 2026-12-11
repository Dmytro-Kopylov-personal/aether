//! Unit tests for MQTT protocol version detection

use aether::proxy::protocol::{ProtocolVersion, UnifiedPacket};
use bytes::BytesMut;
use mqttbytes::v4::Connect as V4Connect;
use mqttbytes::v4::Packet as V4Packet;

#[test]
fn test_protocol_version_detection_v311() {
    // Create a simple MQTT 3.1.1 CONNECT packet
    let connect = V4Connect::new("test_client");
    let packet = V4Packet::Connect(connect);

    let mut buf = BytesMut::new();
    aether::proxy::write_packet(&packet, &mut buf).unwrap();

    // Detect protocol version
    let version = ProtocolVersion::detect_from_connect(&buf);
    assert_eq!(version, Some(ProtocolVersion::V311));
}

#[test]
fn test_protocol_version_as_u8() {
    assert_eq!(ProtocolVersion::V311.as_u8(), 4);
    assert_eq!(ProtocolVersion::V5.as_u8(), 5);
}

#[test]
fn test_unified_packet_parse_v311() {
    // Create MQTT 3.1.1 CONNECT packet
    let connect = V4Connect::new("test_client");
    let packet = V4Packet::Connect(connect);

    let mut buf = BytesMut::new();
    aether::proxy::write_packet(&packet, &mut buf).unwrap();

    // Parse as unified packet
    let unified = UnifiedPacket::parse(&buf, ProtocolVersion::V311).unwrap();

    assert!(
        matches!(unified, UnifiedPacket::V4(_)),
        "Expected V4 packet"
    );
}

#[test]
fn test_unified_packet_packet_type() {
    let connect = V4Connect::new("test_client");
    let packet = V4Packet::Connect(connect);

    let mut buf = BytesMut::new();
    aether::proxy::write_packet(&packet, &mut buf).unwrap();

    let unified = UnifiedPacket::parse(&buf, ProtocolVersion::V311).unwrap();
    let packet_type = unified.packet_type();

    assert!(packet_type.contains("CONNECT"));
}
