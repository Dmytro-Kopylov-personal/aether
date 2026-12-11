//! MQTT 5.0 integration tests through the transparent proxy

#[path = "../common/mod.rs"]
mod common;

use anyhow::Result;
use common::{TestBroker, TestMqtt5Client, TestProxy};
use rumqttc::QoS;
use std::time::Duration;

#[tokio::test]
async fn test_mqtt5_connect_publish_round_trip() -> Result<()> {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    let mut client = TestMqtt5Client::connect("127.0.0.1", proxy.port(), "mqtt5-roundtrip").await?;
    client.subscribe("mqtt5/roundtrip", QoS::AtMostOnce).await?;
    client
        .publish("mqtt5/roundtrip", "hello mqtt5", QoS::AtMostOnce)
        .await?;

    let received = client.wait_for_message(Duration::from_secs(5)).await?;
    assert_eq!(received.topic, "mqtt5/roundtrip");
    assert_eq!(received.payload_str()?, "hello mqtt5");

    client.disconnect().await?;
    Ok(())
}

#[tokio::test]
async fn test_mqtt5_subscribe_receive() -> Result<()> {
    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;

    let mut subscriber =
        TestMqtt5Client::connect("127.0.0.1", proxy.port(), "mqtt5-subscriber").await?;
    let publisher = TestMqtt5Client::connect("127.0.0.1", proxy.port(), "mqtt5-publisher").await?;

    subscriber.subscribe("mqtt5/sub", QoS::AtLeastOnce).await?;
    publisher
        .publish("mqtt5/sub", "from publisher", QoS::AtLeastOnce)
        .await?;

    let received = subscriber.wait_for_message(Duration::from_secs(5)).await?;
    assert_eq!(received.topic, "mqtt5/sub");
    assert_eq!(received.payload_str()?, "from publisher");
    assert_eq!(received.qos, QoS::AtLeastOnce);

    subscriber.disconnect().await?;
    publisher.disconnect().await?;
    Ok(())
}
