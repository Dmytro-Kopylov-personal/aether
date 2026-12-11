//! Integration tests for backend reconnection functionality

#[path = "../common/mod.rs"]
mod common;

use common::broker::TestBroker;
use common::client::TestMqttClient;
use common::proxy::TestProxy;
use tokio::time::{sleep, Duration};

#[tokio::test]
async fn test_backend_reconnect_after_disconnect() {
    use common::utils::find_available_port;

    // Pick a fixed port so the restarted broker binds the same address the proxy knows about
    let broker_port = find_available_port();

    // Start broker on that port
    let broker = TestBroker::start_on_port(broker_port).await;

    // Start proxy pointing at the fixed broker port
    let proxy = TestProxy::start_with_backend("localhost", broker_port).await;

    // Connect client
    let mut client = TestMqttClient::connect("127.0.0.1", proxy.port(), "test_reconnect_client")
        .await
        .expect("Failed to connect");

    // Publish a message (should succeed)
    client
        .publish("test/topic", "message 1", rumqttc::QoS::AtMostOnce)
        .await
        .expect("Failed to publish");

    // Stop broker (simulate backend failure)
    drop(broker);
    sleep(Duration::from_millis(500)).await;

    // Try to publish (will fail, but proxy should attempt reconnect)
    let _result = client
        .publish("test/topic", "message 2", rumqttc::QoS::AtMostOnce)
        .await;

    // Restart broker on the SAME port so the proxy can reconnect
    let _broker = TestBroker::start_on_port(broker_port).await;

    // Wait for reconnection: default backoff starts at 100 ms and doubles.
    // 5 seconds is comfortably longer than the first several retry attempts.
    sleep(Duration::from_secs(5)).await;

    // Publish should work again after reconnection
    client
        .publish("test/topic", "message 3", rumqttc::QoS::AtMostOnce)
        .await
        .expect("Failed to publish after reconnect");

    // Cleanup
    drop(proxy);
}
