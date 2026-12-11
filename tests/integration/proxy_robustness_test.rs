//! Integration tests for proxy robustness under adverse conditions

#[path = "../common/mod.rs"]
mod common;

use common::broker::TestBroker;
use common::client::TestMqttClient;
use common::proxy::TestProxy;
use tokio::io::AsyncWriteExt;
use tokio::time::{sleep, Duration};

/// Send garbage bytes to the proxy and verify the proxy survives (does not crash)
/// and continues to accept new valid connections afterward.
#[tokio::test]
async fn test_malformed_packet_closes_connection() {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;
    let proxy_port = proxy.port();

    // Connect a raw TCP socket and send garbage bytes followed by a half-close.
    // The proxy's read loop will hit an "Invalid remaining length" or unexpected
    // EOF error, log a warning, and break — the proxy must NOT crash.
    let mut raw = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", proxy_port))
        .await
        .expect("Should be able to connect raw TCP to proxy");

    // These 5 bytes trigger the malformed-remaining-length path in read_packet_into:
    // header=0x10, then four 0xFF continuation bytes → multiplier overflows → error.
    let garbage: &[u8] = &[0x10, 0xFF, 0xFF, 0xFF, 0xFF];
    raw.write_all(garbage)
        .await
        .expect("Should be able to write garbage bytes");

    // Half-close the write side so the proxy sees EOF if it needs more bytes.
    raw.shutdown()
        .await
        .expect("Should be able to shut down write half");

    // Give the proxy time to process the error and clean up.
    sleep(Duration::from_millis(500)).await;

    // Verify the proxy is still healthy by connecting a valid MQTT client.
    let mut valid_client =
        TestMqttClient::connect("127.0.0.1", proxy_port, "healthy_client_after_garbage")
            .await
            .expect("Proxy should still accept valid MQTT connections after malformed packet");

    valid_client
        .subscribe("robustness/test", rumqttc::QoS::AtMostOnce)
        .await
        .expect("Should be able to subscribe");

    valid_client
        .publish("robustness/test", "still alive", rumqttc::QoS::AtMostOnce)
        .await
        .expect("Should be able to publish after malformed packet incident");

    let msg = valid_client
        .wait_for_message(Duration::from_secs(3))
        .await
        .expect("Should receive the published message");
    assert_eq!(msg.payload_str().unwrap(), "still alive");

    drop(proxy);
    drop(broker);
}

/// Abruptly drop a connected MQTT client mid-stream and verify the proxy
/// continues operating normally for new clients.
#[tokio::test]
async fn test_client_disconnect_mid_stream() {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;
    let proxy_port = proxy.port();

    // Connect first client and subscribe
    let mut client1 = TestMqttClient::connect("127.0.0.1", proxy_port, "disconnect_test_client1")
        .await
        .expect("Failed to connect client1");

    client1
        .subscribe("mid/stream/topic", rumqttc::QoS::AtMostOnce)
        .await
        .expect("Failed to subscribe");

    // Publish several messages
    for i in 0..5 {
        client1
            .publish(
                "mid/stream/topic",
                &format!("msg-{}", i),
                rumqttc::QoS::AtMostOnce,
            )
            .await
            .expect("Failed to publish");
    }

    // Abruptly drop the client (no DISCONNECT packet)
    drop(client1);
    sleep(Duration::from_millis(300)).await;

    // Connect a new client and verify the proxy is still working
    let mut client2 = TestMqttClient::connect("127.0.0.1", proxy_port, "post_disconnect_client2")
        .await
        .expect("Proxy should still accept new connections after abrupt disconnect");

    client2
        .subscribe("mid/stream/verify", rumqttc::QoS::AtMostOnce)
        .await
        .expect("New client should be able to subscribe");

    client2
        .publish(
            "mid/stream/verify",
            "proxy is alive",
            rumqttc::QoS::AtMostOnce,
        )
        .await
        .expect("New client should be able to publish");

    let msg = client2
        .wait_for_message(Duration::from_secs(3))
        .await
        .expect("New client should receive its published message");

    assert_eq!(msg.payload_str().unwrap(), "proxy is alive");

    drop(proxy);
    drop(broker);
}
