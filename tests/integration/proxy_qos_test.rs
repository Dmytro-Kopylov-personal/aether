//! Integration tests for QoS handling through the proxy

#[path = "../common/mod.rs"]
mod common;

use common::broker::TestBroker;
use common::client::TestMqttClient;
use common::proxy::TestProxy;
use tokio::time::Duration;

/// Verify that a QoS 1 PUBLISH flows correctly through the proxy (PUBACK round-trip).
#[tokio::test]
async fn test_qos1_ack_received() {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    let mut subscriber = TestMqttClient::connect("127.0.0.1", proxy.port(), "qos1_subscriber")
        .await
        .expect("Failed to connect subscriber");

    subscriber
        .subscribe("qos/one/topic", rumqttc::QoS::AtLeastOnce)
        .await
        .expect("Failed to subscribe with QoS 1");

    let mut publisher = TestMqttClient::connect("127.0.0.1", proxy.port(), "qos1_publisher")
        .await
        .expect("Failed to connect publisher");

    // publish_and_wait waits for PUBACK before returning
    publisher
        .publish_and_wait("qos/one/topic", "qos1-payload", rumqttc::QoS::AtLeastOnce)
        .await
        .expect("QoS 1 publish (with PUBACK) should succeed through proxy");

    let msg = subscriber
        .wait_for_message(Duration::from_secs(5))
        .await
        .expect("Should receive QoS 1 message through proxy");

    assert_eq!(msg.payload_str().unwrap(), "qos1-payload");
    assert_eq!(msg.qos, rumqttc::QoS::AtLeastOnce);

    drop(proxy);
    drop(broker);
}

/// Connect 3 clients simultaneously, each publishing 10 messages to its own
/// topic and verifying it receives all 10 back.
#[tokio::test]
async fn test_multiple_clients_concurrent() {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;
    let proxy_port = proxy.port();

    const NUM_CLIENTS: usize = 3;
    const MSGS_PER_CLIENT: usize = 10;

    let mut handles = Vec::new();

    for client_idx in 0..NUM_CLIENTS {
        let topic = format!("concurrent/client{}/data", client_idx);

        let handle = tokio::spawn(async move {
            let sub_id = format!("concurrent_sub_{}", client_idx);
            let pub_id = format!("concurrent_pub_{}", client_idx);

            let mut subscriber = TestMqttClient::connect("127.0.0.1", proxy_port, &sub_id)
                .await
                .expect("Failed to connect subscriber");

            subscriber
                .subscribe(&topic, rumqttc::QoS::AtMostOnce)
                .await
                .expect("Failed to subscribe");

            let mut publisher = TestMqttClient::connect("127.0.0.1", proxy_port, &pub_id)
                .await
                .expect("Failed to connect publisher");

            for msg_idx in 0..MSGS_PER_CLIENT {
                publisher
                    .publish(
                        &topic,
                        &format!("client{}-msg{}", client_idx, msg_idx),
                        rumqttc::QoS::AtMostOnce,
                    )
                    .await
                    .expect("Failed to publish");
            }

            // Collect all expected messages
            let mut received = 0usize;
            for _ in 0..MSGS_PER_CLIENT {
                subscriber
                    .wait_for_message(Duration::from_secs(5))
                    .await
                    .unwrap_or_else(|_| {
                        panic!(
                            "client{} timed out waiting for message {} of {}",
                            client_idx, received, MSGS_PER_CLIENT
                        )
                    });
                received += 1;
            }

            assert_eq!(
                received, MSGS_PER_CLIENT,
                "client{} expected {} messages, got {}",
                client_idx, MSGS_PER_CLIENT, received
            );
        });

        handles.push(handle);
    }

    for handle in handles {
        handle.await.expect("Client task panicked");
    }

    drop(proxy);
    drop(broker);
}
