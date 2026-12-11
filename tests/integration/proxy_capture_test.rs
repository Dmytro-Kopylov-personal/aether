#[path = "../common/mod.rs"]
mod common;

use anyhow::Result;
use common::*;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::time::Duration;

#[tokio::test]
async fn test_proxy_with_capture() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let events_file = temp_dir.path().join("capture.jsonl");

    let broker = TestBroker::start().await;
    let proxy = TestProxy::with_events_file(broker.port(), &events_file).await;

    let mut client =
        TestMqttClient::connect("127.0.0.1", proxy.port(), "capture_test_client").await?;
    client
        .subscribe("test/capture", rumqttc::QoS::AtMostOnce)
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    client
        .publish(
            "test/capture",
            "Hello from capture test!",
            rumqttc::QoS::AtMostOnce,
        )
        .await?;
    let received = client.wait_for_message(Duration::from_secs(5)).await?;
    assert_eq!(received.topic, "test/capture");

    tokio::time::sleep(Duration::from_millis(500)).await;
    let events: Vec<Value> = fs::read_to_string(&events_file)?
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()?;

    assert!(!events.is_empty(), "Should capture at least one event");

    let mut by_type: HashMap<String, usize> = HashMap::new();
    let mut saw_capture = false;
    for event in &events {
        if let Some(mqtt) = event.get("kind").and_then(|k| k.get("Mqtt")) {
            if let Some(packet_type) = mqtt.get("packet_type").and_then(|v| v.as_str()) {
                *by_type.entry(packet_type.to_string()).or_insert(0) += 1;
            }
            if mqtt.get("topic").and_then(|v| v.as_str()) == Some("test/capture") {
                saw_capture = true;
            }
        }
    }

    assert!(saw_capture, "Should capture MQTT traffic for test/capture");
    assert!(!by_type.is_empty(), "Should record MQTT packet types");
    // Verify no stale 'summary' field in output
    for event in &events {
        assert!(
            event.get("summary").is_none(),
            "Event should not have 'summary' field"
        );
    }
    Ok(())
}
