use aether::proxy::write_packet;
use bytes::BytesMut;
use mqttbytes::v4::{Connect, Packet, Publish};
use mqttbytes::QoS;

/// Test that the proxy can encode MQTT packets correctly
#[tokio::test]
async fn test_packet_encoding() {
    // Test encoding a CONNECT packet using the new() method
    let connect = Connect::new("test_client");
    let packet = Packet::Connect(connect);

    let mut buf = BytesMut::new();
    let result = write_packet(&packet, &mut buf);
    assert!(result.is_ok(), "Should encode CONNECT packet");
    assert!(!buf.is_empty(), "Buffer should contain encoded packet");
}

/// Test that the proxy can encode a PUBLISH packet
#[tokio::test]
async fn test_publish_encoding() {
    let publish = Publish::new(
        "test/topic",
        QoS::AtMostOnce,
        BytesMut::from("test payload"),
    );
    let packet = Packet::Publish(publish);

    let mut buf = BytesMut::new();
    let result = write_packet(&packet, &mut buf);
    assert!(result.is_ok(), "Should encode PUBLISH packet");
    assert!(!buf.is_empty(), "Buffer should contain encoded packet");
}

/// Test that the proxy can handle multiple packet types
#[tokio::test]
async fn test_all_packet_types() {
    let packets = vec![Packet::PingReq, Packet::PingResp, Packet::Disconnect];

    for packet in packets {
        let mut buf = BytesMut::new();
        let result = write_packet(&packet, &mut buf);
        assert!(result.is_ok(), "Should encode {:?} packet", packet);
        assert!(!buf.is_empty(), "Buffer should contain encoded packet");
    }
}
