//! Integration tests for MQTT 5.0 forwarding

use aether::proxy::protocol::{ProtocolVersion, UnifiedPacket};
use bytes::BytesMut;
use mqttbytes::v5;

#[test]
fn test_mqtt5_connect_detection() {
    // Create MQTT 5.0 CONNECT packet
    let connect = v5::Connect::new("test_client_mqtt5");
    let packet = v5::Packet::Connect(connect);

    // Test protocol detection - write using our unified packet writer
    let unified = UnifiedPacket::V5(Box::new(packet));
    let mut buf = BytesMut::new();
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();

    let detected = ProtocolVersion::detect_from_connect(&buf);
    assert_eq!(detected, Some(ProtocolVersion::V5));
}

#[test]
fn test_mqtt5_publish_parsing() {
    // Create MQTT 5.0 PUBLISH packet with QoS 0 (no packet ID needed)
    let publish = v5::Publish::new("test/topic", mqttbytes::QoS::AtMostOnce, b"test payload");
    let packet = v5::Packet::Publish(publish);

    // Test unified packet creation and writing
    let unified = UnifiedPacket::V5(Box::new(packet.clone()));
    let mut buf = BytesMut::new();
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();

    // Verify we can parse it back
    let parsed = UnifiedPacket::parse(&buf, ProtocolVersion::V5).unwrap();
    assert!(parsed.is_publish());
    assert_eq!(parsed.topic(), Some("test/topic".to_string()));
    assert_eq!(
        parsed
            .payload()
            .map(|p| String::from_utf8(p.to_vec()).unwrap()),
        Some("test payload".to_string())
    );
}

#[test]
fn test_mqtt5_protocol_detection() {
    // Test MQTT 5.0 CONNECT detection
    let connect = v5::Connect::new("test");
    let packet = v5::Packet::Connect(connect);

    let unified = UnifiedPacket::V5(Box::new(packet));
    let mut buf = BytesMut::new();
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();

    let version = ProtocolVersion::detect_from_connect(&buf);
    assert_eq!(version, Some(ProtocolVersion::V5));

    // Test MQTT 3.1.1 CONNECT detection
    let connect_v4 = mqttbytes::v4::Connect::new("test");
    let packet_v4 = mqttbytes::v4::Packet::Connect(connect_v4);

    let mut buf_v4 = BytesMut::new();
    aether::proxy::write_packet(&packet_v4, &mut buf_v4).unwrap();

    let version_v4 = ProtocolVersion::detect_from_connect(&buf_v4);
    assert_eq!(version_v4, Some(ProtocolVersion::V311));
}

#[test]
fn test_mqtt5_all_packet_types() {
    // Test that we can write all MQTT 5.0 packet types
    let mut buf = BytesMut::new();

    // Connect
    let connect = v5::Connect::new("test");
    let unified = UnifiedPacket::V5(Box::new(v5::Packet::Connect(connect)));
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();
    assert!(!buf.is_empty());

    // Publish (QoS 0 doesn't need packet ID)
    buf.clear();
    let publish = v5::Publish::new("test/topic", mqttbytes::QoS::AtMostOnce, b"payload");
    let unified = UnifiedPacket::V5(Box::new(v5::Packet::Publish(publish)));
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();
    assert!(!buf.is_empty());

    // PingReq (simple packet, no packet ID needed)
    buf.clear();
    let unified = UnifiedPacket::V5(Box::new(v5::Packet::PingReq));
    aether::proxy::protocol::write_unified_packet(&unified, &mut buf).unwrap();
    assert!(!buf.is_empty());
}
