#![allow(dead_code)]

#[path = "../common/mod.rs"]
mod common;

use anyhow::{Context, Result};
use common::*;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};
use tokio::time::sleep;

const MESSAGES_TO_SEND: usize = 10000;
const MESSAGE_SIZE: usize = 100;
const LATENCY_SAMPLES: usize = 100;

struct BenchmarkMetrics {
    messages_sent: usize,
    messages_received: usize,
    total_duration: Duration,
    latencies: Vec<Duration>,
}

impl BenchmarkMetrics {
    fn throughput_msg_per_sec(&self) -> f64 {
        self.messages_received as f64 / self.total_duration.as_secs_f64()
    }
    fn latency_avg(&self) -> Duration {
        if self.latencies.is_empty() {
            return Duration::ZERO;
        }
        let total: Duration = self.latencies.iter().sum();
        total / self.latencies.len() as u32
    }
}

async fn benchmark_throughput_and_latency(
    client: &mut TestMqttClient,
    topic: &str,
    num_messages: usize,
    latency_samples: usize,
) -> Result<BenchmarkMetrics> {
    let payload = "x".repeat(MESSAGE_SIZE);
    client.subscribe(topic, rumqttc::QoS::AtMostOnce).await?;
    sleep(Duration::from_millis(100)).await;
    let start = Instant::now();
    for i in 0..num_messages {
        client
            .publish(topic, &payload, rumqttc::QoS::AtMostOnce)
            .await?;
        if i % 1000 == 0 {
            tokio::task::yield_now().await;
        }
    }
    let mut received = 0;
    let deadline = start + Duration::from_secs(120);
    while received < num_messages && Instant::now() < deadline {
        if let Ok(Ok(_)) = tokio::time::timeout(
            Duration::from_millis(500),
            client.wait_for_message(Duration::from_millis(500)),
        )
        .await
        {
            received += 1;
        }
    }
    let total_duration = start.elapsed();
    sleep(Duration::from_millis(500)).await;
    let mut latencies = Vec::new();
    for _ in 0..latency_samples {
        let send_time = Instant::now();
        client
            .publish(topic, &payload, rumqttc::QoS::AtMostOnce)
            .await?;
        if client
            .wait_for_message(Duration::from_secs(5))
            .await
            .is_ok()
        {
            latencies.push(send_time.elapsed());
        }
        sleep(Duration::from_millis(10)).await;
    }
    Ok(BenchmarkMetrics {
        messages_sent: num_messages,
        messages_received: received,
        total_duration,
        latencies,
    })
}

fn print_metrics(label: &str, metrics: &BenchmarkMetrics) {
    println!(
        "
{}:",
        label
    );
    println!("  Messages sent:     {}", metrics.messages_sent);
    println!("  Messages received: {}", metrics.messages_received);
    println!(
        "  Duration:          {:.2}s",
        metrics.total_duration.as_secs_f64()
    );
    println!(
        "  Throughput:        {:.2} msg/s",
        metrics.throughput_msg_per_sec()
    );
    println!(
        "  Avg Latency:       {:.2}ms",
        metrics.latency_avg().as_secs_f64() * 1000.0
    );
}

fn compare_metrics(baseline: &BenchmarkMetrics, test: &BenchmarkMetrics, label: &str) {
    let throughput_diff = test.throughput_msg_per_sec() - baseline.throughput_msg_per_sec();
    let throughput_pct = (throughput_diff / baseline.throughput_msg_per_sec()) * 100.0;
    println!(
        "
{} vs Baseline:",
        label
    );
    println!(
        "  Throughput: {:.2} msg/s ({:+.2}%, {:.2} msg/s)",
        test.throughput_msg_per_sec(),
        throughput_pct,
        throughput_diff
    );
    println!("  Overhead:   {:.2}%", -throughput_pct);
}

async fn start_websocket_capture_client(ws_url: &str, output_file: &Path) -> Result<Child> {
    let mut cmd = Command::new("cargo");
    cmd.args([
        "run",
        "--example",
        "websocket_capture_client",
        "--",
        "--ws-url",
        ws_url,
        "--output",
        output_file.to_str().unwrap(),
    ]);
    cmd.stdout(std::process::Stdio::null());
    cmd.stderr(std::process::Stdio::null());
    let child = cmd
        .spawn()
        .context("Failed to start WebSocket capture client")?;
    sleep(Duration::from_millis(500)).await;
    Ok(child)
}

#[tokio::test]
#[ignore]
async fn benchmark_websocket_overhead() -> Result<()> {
    let broker = TestBroker::start().await;
    let mut baseline_client =
        TestMqttClient::connect("127.0.0.1", broker.port(), "bench_baseline").await?;
    let baseline = benchmark_throughput_and_latency(
        &mut baseline_client,
        "bench/test",
        MESSAGES_TO_SEND,
        LATENCY_SAMPLES,
    )
    .await?;
    print_metrics("Baseline (Direct Broker)", &baseline);

    let proxy = TestProxy::start_with_websocket(broker.port(), Some(9001)).await;
    let temp_dir = tempfile::tempdir()?;
    let capture_file = temp_dir.path().join("websocket_capture.jsonl");
    let mut capture_client =
        start_websocket_capture_client("ws://127.0.0.1:9001", &capture_file).await?;
    sleep(Duration::from_millis(500)).await;

    let mut proxy_client =
        TestMqttClient::connect("127.0.0.1", proxy.port(), "bench_websocket").await?;
    let proxy_metrics = benchmark_throughput_and_latency(
        &mut proxy_client,
        "bench/test",
        MESSAGES_TO_SEND,
        LATENCY_SAMPLES,
    )
    .await?;
    print_metrics("Proxy (WebSocket Streaming)", &proxy_metrics);
    let _ = capture_client.kill();
    sleep(Duration::from_millis(200)).await;

    if capture_file.exists() {
        let event_count = std::fs::read_to_string(&capture_file)?
            .lines()
            .filter(|l| !l.trim().is_empty())
            .count();
        println!(
            "
WebSocket capture: {} events captured to {}",
            event_count,
            capture_file.display()
        );
    }
    compare_metrics(&baseline, &proxy_metrics, "Proxy (WebSocket)");
    Ok(())
}
