use aether::proxy::write_packet;
use bytes::BytesMut;
use mqttbytes::v4::{Connect, ConnectReturnCode, ConnAck, Packet, Publish, QoS};

/// Test that the proxy can encode MQTT packets correctly
#[tokio::test]
async fn test_packet_encoding() {
    // Test encoding a CONNECT packet
    let connect = Connect {
        protocol: mqttbytes::v4::Protocol::MQTT(4),
        keep_alive: 60,
        client_id: "test_client".to_string(),
        clean_session: true,
        last_will: None,
        username: None,
        password: None,
    };
    let packet = Packet::Connect(connect);
    
    let mut buf = BytesMut::new();
    let result = write_packet(&packet, &mut buf);
    assert!(result.is_ok(), "Should encode CONNECT packet");
    assert!(!buf.is_empty(), "Buffer should contain encoded packet");
}

/// Test that the proxy can encode a PUBLISH packet
#[tokio::test]
async fn test_publish_encoding() {
    let publish = Publish {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "test/topic".to_string(),
        pkid: None,
        payload: BytesMut::from("test payload"),
    };
    let packet = Packet::Publish(publish);
    
    let mut buf = BytesMut::new();
    let result = write_packet(&packet, &mut buf);
    assert!(result.is_ok(), "Should encode PUBLISH packet");
    assert!(!buf.is_empty(), "Buffer should contain encoded packet");
}

/// Test that the proxy can encode a CONNACK packet
#[tokio::test]
async fn test_connack_encoding() {
    let connack = ConnAck {
        session_present: false,
        code: ConnectReturnCode::Accepted,
    };
    let packet = Packet::ConnAck(connack);
    
    let mut buf = BytesMut::new();
    let result = write_packet(&packet, &mut buf);
    assert!(result.is_ok(), "Should encode CONNACK packet");
    assert!(!buf.is_empty(), "Buffer should contain encoded packet");
}

/// Test that the proxy can handle multiple packet types
#[tokio::test]
async fn test_all_packet_types() {
    let packets = vec![
        Packet::PingReq,
        Packet::PingResp,
        Packet::Disconnect,
    ];
    
    for packet in packets {
        let mut buf = BytesMut::new();
        let result = write_packet(&packet, &mut buf);
        assert!(result.is_ok(), "Should encode {:?} packet", packet);
        assert!(!buf.is_empty(), "Buffer should contain encoded packet");
    }
}
