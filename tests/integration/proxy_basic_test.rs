//! Basic proxy integration tests with real MQTT clients

#[path = "../common/mod.rs"]
mod common;

use anyhow::Result;
use common::*;
use std::time::Duration;

/// Test basic proxy passthrough: client -> proxy -> broker
#[tokio::test]
async fn test_proxy_passthrough() -> Result<()> {
    // Start test broker
    let broker = TestBroker::start().await;

    // Start proxy pointing to broker
    let proxy = TestProxy::start(broker.port()).await;

    // Create client connected to proxy
    let mut client = TestMqttClient::connect("127.0.0.1", proxy.port(), "test_client").await?;

    // Subscribe to topic
    client
        .subscribe("test/topic", rumqttc::QoS::AtMostOnce)
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Publish message
    eprintln!("[Test] Publishing message to test/topic");
    client
        .publish("test/topic", "hello world", rumqttc::QoS::AtMostOnce)
        .await?;
    eprintln!("[Test] Message published, waiting for delivery...");

    // Wait for message delivery
    let received = client.wait_for_message(Duration::from_secs(5)).await?;
    eprintln!("[Test] Message received!");

    assert_eq!(received.topic, "test/topic");
    assert_eq!(received.payload_str()?, "hello world");

    Ok(())
}

/// Test CONNECT/CONNACK flow
#[tokio::test]
async fn test_connect_connack() -> Result<()> {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    // Client should connect successfully
    let _client = TestMqttClient::connect("127.0.0.1", proxy.port(), "connect_test").await?;

    Ok(())
}

/// Test multiple clients
#[tokio::test]
async fn test_multiple_clients() -> Result<()> {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    // Create multiple clients
    let mut client1 = TestMqttClient::connect("127.0.0.1", proxy.port(), "client1").await?;
    let mut client2 = TestMqttClient::connect("127.0.0.1", proxy.port(), "client2").await?;

    // Client1 subscribes
    client1
        .subscribe("test/topic", rumqttc::QoS::AtMostOnce)
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Client2 publishes
    client2
        .publish(
            "test/topic",
            "message from client2",
            rumqttc::QoS::AtMostOnce,
        )
        .await?;

    // Client1 should receive
    let received = client1.wait_for_message(Duration::from_secs(2)).await?;
    assert_eq!(received.payload_str()?, "message from client2");

    Ok(())
}

/// Test QoS levels
#[tokio::test]
async fn test_qos_levels() -> Result<()> {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    let mut client = TestMqttClient::connect("127.0.0.1", proxy.port(), "qos_test").await?;
    client
        .subscribe("test/topic", rumqttc::QoS::ExactlyOnce)
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Test QoS 0
    client
        .publish("test/topic", "qos0", rumqttc::QoS::AtMostOnce)
        .await?;
    let received = client.wait_for_message(Duration::from_secs(2)).await?;
    assert_eq!(received.payload_str()?, "qos0");

    // Test QoS 1
    client
        .publish("test/topic", "qos1", rumqttc::QoS::AtLeastOnce)
        .await?;
    let received = client.wait_for_message(Duration::from_secs(2)).await?;
    assert_eq!(received.payload_str()?, "qos1");

    Ok(())
}
