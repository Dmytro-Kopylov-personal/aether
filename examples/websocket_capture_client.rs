//! WebSocket capture client
//!
//! Connects to the proxy's WebSocket event stream, receives JSON-encoded events,
//! and writes them to a file. Useful for testing and debugging.
//!
//! Usage:
//!   cargo run --example websocket_capture_client -- --ws-url ws://localhost:9001 --output events.jsonl

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::StreamExt;
use std::fs::OpenOptions;
use std::io::Write;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Parser, Debug)]
#[command(name = "websocket_capture_client")]
#[command(about = "Capture events from WebSocket stream and write to JSON file")]
struct Args {
    /// WebSocket URL to connect to
    ///
    /// Example: ws://localhost:9001
    #[arg(long, default_value = "ws://127.0.0.1:9001")]
    ws_url: String,

    /// Output file path (JSONL format - one JSON event per line)
    ///
    /// If not specified, events are printed to stdout
    #[arg(short, long)]
    output: Option<String>,

    /// Print events to stdout in addition to file
    #[arg(long)]
    print: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    println!("Connecting to WebSocket: {}", args.ws_url);

    // Connect to WebSocket server
    let (ws_stream, _) = connect_async(&args.ws_url)
        .await
        .context("Failed to connect to WebSocket server")?;

    println!("Connected! Receiving events...");

    // Open output file if specified
    let mut file: Option<std::fs::File> = if let Some(ref output_path) = args.output {
        Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(output_path)
                .context(format!("Failed to open output file: {}", output_path))?,
        )
    } else {
        None
    };

    let (mut _write, mut read) = ws_stream.split();
    let mut event_count = 0u64;

    // Receive and process events
    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                // Validate JSON and pretty-print or compact
                match serde_json::from_str::<serde_json::Value>(&text) {
                    Ok(json_value) => {
                        event_count += 1;

                        let json_str = serde_json::to_string(&json_value)
                            .context("Failed to serialize event to JSON")?;

                        if let Some(ref mut f) = file {
                            writeln!(f, "{}", json_str)
                                .context("Failed to write to output file")?;
                            f.flush().context("Failed to flush output file")?;
                        }

                        if args.print || file.is_none() {
                            println!("[Event {}] {}", event_count, json_str);
                        }

                        if event_count.is_multiple_of(100) {
                            eprintln!("Received {} events...", event_count);
                        }
                    }
                    Err(e) => {
                        eprintln!("Warning: Failed to parse JSON event: {}", e);
                    }
                }
            }
            Ok(Message::Binary(_)) => {
                eprintln!("Warning: Received binary message (expected text JSON)");
            }
            Ok(Message::Close(_)) => {
                println!("WebSocket connection closed by server");
                break;
            }
            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {
                // Ignore ping/pong
            }
            Err(e) => {
                eprintln!("WebSocket error: {}", e);
                break;
            }
            _ => {}
        }
    }

    println!("\nCapture complete. Total events: {}", event_count);
    if let Some(ref output_path) = args.output {
        println!("Events saved to: {}", output_path);
    }

    Ok(())
}
