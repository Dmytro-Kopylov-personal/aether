//! Proxy performance benchmark comparing direct connection vs proxy with/without TLS

#[path = "../common/mod.rs"]
mod common;

use anyhow::Result;
use common::*;
use std::time::{Duration, Instant};
use tokio::time::sleep;

const MESSAGES_TO_SEND: usize = 10000;
const MESSAGE_SIZE: usize = 100; // bytes

async fn benchmark_throughput(
    client: &mut TestMqttClient,
    topic: &str,
    num_messages: usize,
) -> Result<BenchmarkResult> {
    let payload = "x".repeat(MESSAGE_SIZE);

    // Subscribe first
    client.subscribe(topic, rumqttc::QoS::AtMostOnce).await?;
    sleep(Duration::from_millis(100)).await;

    let start = Instant::now();

    // Send messages as fast as possible
    for i in 0..num_messages {
        client
            .publish(topic, &payload, rumqttc::QoS::AtMostOnce)
            .await?;

        // Small yield to avoid overwhelming the system
        if i % 1000 == 0 {
            tokio::task::yield_now().await;
        }
    }

    let send_duration = start.elapsed();

    // Wait for all messages to be received
    let receive_start = Instant::now();
    let mut received = 0;
    let timeout_duration = Duration::from_secs(120); // Increased timeout for TLS
    let deadline = receive_start + timeout_duration;
    let mut consecutive_timeouts = 0;
    const MAX_CONSECUTIVE_TIMEOUTS: usize = 100; // Allow up to 10 seconds of consecutive timeouts

    while received < num_messages && Instant::now() < deadline {
        // Use longer timeout for TLS (500ms vs 200ms for plain)
        let message_timeout = Duration::from_millis(500);
        match tokio::time::timeout(message_timeout, client.wait_for_message(message_timeout)).await
        {
            Ok(Ok(_)) => {
                received += 1;
                consecutive_timeouts = 0; // Reset on successful receive
            }
            Ok(Err(e)) => {
                eprintln!("Error receiving message: {}", e);
                // Don't break immediately - might be transient
                consecutive_timeouts += 1;
                if consecutive_timeouts > MAX_CONSECUTIVE_TIMEOUTS {
                    eprintln!("Too many consecutive errors, stopping receive loop");
                    break;
                }
            }
            Err(_) => {
                // Timeout - continue waiting but track consecutive timeouts
                consecutive_timeouts += 1;
                if consecutive_timeouts > MAX_CONSECUTIVE_TIMEOUTS {
                    eprintln!("Too many consecutive timeouts ({}), stopping receive loop. Received {}/{} messages", 
                              consecutive_timeouts, received, num_messages);
                    break;
                }
            }
        }
    }

    let receive_duration = receive_start.elapsed();
    let total_duration = start.elapsed();

    Ok(BenchmarkResult {
        messages_sent: num_messages,
        messages_received: received,
        send_duration,
        receive_duration,
        total_duration,
    })
}

async fn benchmark_latency(
    client: &mut TestMqttClient,
    topic: &str,
    num_samples: usize,
) -> Result<LatencyBenchmark> {
    let payload = "x".repeat(MESSAGE_SIZE);

    // Subscribe first
    client.subscribe(topic, rumqttc::QoS::AtMostOnce).await?;
    sleep(Duration::from_millis(100)).await;

    let mut latencies = Vec::new();

    for _ in 0..num_samples {
        let send_time = Instant::now();
        client
            .publish(topic, &payload, rumqttc::QoS::AtMostOnce)
            .await?;

        // Wait for echo
        match client.wait_for_message(Duration::from_secs(5)).await {
            Ok(_) => {
                let latency = send_time.elapsed();
                latencies.push(latency);
            }
            Err(e) => {
                eprintln!("Failed to receive message: {}", e);
            }
        }

        // Small delay between samples
        sleep(Duration::from_millis(10)).await;
    }

    if latencies.is_empty() {
        return Err(anyhow::anyhow!("No latency samples collected"));
    }

    latencies.sort();

    let samples = latencies.len();
    let p50 = latencies[samples / 2];
    let p95 = latencies[(samples * 95) / 100.min(samples)];
    let p99 = latencies[(samples * 99) / 100.min(samples)];
    let total: Duration = latencies.iter().sum();
    let avg = total / samples as u32;

    Ok(LatencyBenchmark {
        samples,
        p50,
        p95,
        p99,
        avg,
    })
}

struct BenchmarkResult {
    messages_sent: usize,
    messages_received: usize,
    send_duration: Duration,
    receive_duration: Duration,
    total_duration: Duration,
}

struct LatencyBenchmark {
    samples: usize,
    p50: Duration,
    p95: Duration,
    p99: Duration,
    avg: Duration,
}

impl std::fmt::Display for BenchmarkResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let send_rate = self.messages_sent as f64 / self.send_duration.as_secs_f64();
        let receive_rate = self.messages_received as f64 / self.receive_duration.as_secs_f64();
        let total_rate = self.messages_received as f64 / self.total_duration.as_secs_f64();

        writeln!(f, "  Messages sent:     {}", self.messages_sent)?;
        writeln!(f, "  Messages received: {}", self.messages_received)?;
        writeln!(f, "  Send duration:     {:?}", self.send_duration)?;
        writeln!(f, "  Receive duration:  {:?}", self.receive_duration)?;
        writeln!(f, "  Total duration:    {:?}", self.total_duration)?;
        writeln!(f, "  Send rate:         {:.2} msg/s", send_rate)?;
        writeln!(f, "  Receive rate:      {:.2} msg/s", receive_rate)?;
        writeln!(f, "  End-to-end rate:   {:.2} msg/s", total_rate)?;
        Ok(())
    }
}

impl std::fmt::Display for LatencyBenchmark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "  Samples:           {}", self.samples)?;
        writeln!(
            f,
            "  Average latency:   {:.2} ms",
            self.avg.as_secs_f64() * 1000.0
        )?;
        writeln!(
            f,
            "  P50 latency:       {:.2} ms",
            self.p50.as_secs_f64() * 1000.0
        )?;
        writeln!(
            f,
            "  P95 latency:       {:.2} ms",
            self.p95.as_secs_f64() * 1000.0
        )?;
        writeln!(
            f,
            "  P99 latency:       {:.2} ms",
            self.p99.as_secs_f64() * 1000.0
        )?;
        Ok(())
    }
}

/// Benchmark 1: Direct connection to broker (baseline)
#[tokio::test]
#[ignore] // Run manually: cargo test --test proxy_performance --release -- --ignored --nocapture
async fn benchmark_direct_connection() -> Result<()> {
    run_benchmark_direct().await
}

/// Benchmark 2: Proxy without TLS
#[tokio::test]
#[ignore]
async fn benchmark_proxy_no_tls() -> Result<()> {
    run_benchmark_proxy_no_tls().await
}

/// Benchmark 3: Proxy with TLS termination
#[tokio::test]
#[ignore]
async fn benchmark_proxy_tls() -> Result<()> {
    run_benchmark_proxy_tls().await
}

/// Run all benchmarks and compare results
#[tokio::test]
#[ignore]
async fn benchmark_all() -> Result<()> {
    println!("\n╔══════════════════════════════════════════════════════════════╗");
    println!("║        Proxy Performance Benchmark Suite                     ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!("\nMessage size: {} bytes", MESSAGE_SIZE);
    println!("Throughput test: {} messages", MESSAGES_TO_SEND);
    println!("Latency test: 1000 samples\n");

    // Run all three benchmarks sequentially
    run_benchmark_direct().await?;

    println!("\n───────────────────────────────────────────────────────────────\n");

    run_benchmark_proxy_no_tls().await?;

    println!("\n───────────────────────────────────────────────────────────────\n");

    run_benchmark_proxy_tls().await?;

    println!("\n╔══════════════════════════════════════════════════════════════╗");
    println!("║                    Benchmark Complete                         ║");
    println!("╚══════════════════════════════════════════════════════════════╝");

    Ok(())
}

// Helper functions to run benchmarks (can be called from tests)
async fn run_benchmark_direct() -> Result<()> {
    println!("\n=== Benchmark: Direct Connection (Baseline) ===");

    let broker = TestBroker::start().await;
    let mut client = TestMqttClient::connect("127.0.0.1", broker.port(), "bench_client").await?;

    println!("\n[Throughput Test]");
    let throughput =
        benchmark_throughput(&mut client, "bench/throughput", MESSAGES_TO_SEND).await?;
    println!("{}", throughput);

    println!("\n[Latency Test]");
    let latency = benchmark_latency(&mut client, "bench/latency", 1000).await?;
    println!("{}", latency);

    Ok(())
}

async fn run_benchmark_proxy_no_tls() -> Result<()> {
    println!("\n=== Benchmark: Proxy (No TLS) ===");

    let broker = TestBroker::start().await;
    let proxy = TestProxy::start(broker.port()).await;
    let mut client = TestMqttClient::connect("127.0.0.1", proxy.port(), "bench_client").await?;

    println!("\n[Throughput Test]");
    let throughput =
        benchmark_throughput(&mut client, "bench/throughput", MESSAGES_TO_SEND).await?;
    println!("{}", throughput);

    println!("\n[Latency Test]");
    let latency = benchmark_latency(&mut client, "bench/latency", 1000).await?;
    println!("{}", latency);

    Ok(())
}

async fn run_benchmark_proxy_tls() -> Result<()> {
    println!("\n=== Benchmark: Proxy (TLS Termination) ===");

    let tls_config = TlsTestConfig::without_client_verification()?;
    let server_cert = tls_config.certs.server_cert_path().to_path_buf();
    let server_key = tls_config.certs.server_key_path().to_path_buf();
    let ca_cert = tls_config.certs.ca_cert_path().to_path_buf();

    let broker = TestBroker::start().await;
    let proxy = TestProxy::with_tls(broker.port(), &server_cert, &server_key).await;
    let mut client =
        TestMqttClient::connect_tls("localhost", proxy.port(), "bench_client", &ca_cert).await?;

    println!("\n[Throughput Test]");
    let throughput =
        benchmark_throughput(&mut client, "bench/throughput", MESSAGES_TO_SEND).await?;
    println!("{}", throughput);

    println!("\n[Latency Test]");
    let latency = benchmark_latency(&mut client, "bench/latency", 1000).await?;
    println!("{}", latency);

    Ok(())
}
