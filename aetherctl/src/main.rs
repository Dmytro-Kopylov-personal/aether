//! aetherctl — CLI client for the Aether MQTT capture proxy.
//!
//! Talks to the Aether HTTP API. Set AETHER_SERVER to point at your instance
//! (defaults to localhost:8080).

mod http;
mod mqtt;

use clap::{Parser, Subcommand};
use http::Client;

const DEFAULT_HOST: &str = "localhost";
const DEFAULT_PORT: u16 = 8080;

fn get_client() -> Result<Client, String> {
    let server = std::env::var("AETHER_SERVER")
        .unwrap_or_else(|_| format!("{}:{}", DEFAULT_HOST, DEFAULT_PORT));
    let api_key = std::env::var("AETHER_API_KEY").ok();
    let (host, port) = parse_host_port(&server)?;
    Client::new(&host, port, api_key)
}

/// Parse "host:port" or "[ipv6]:port" into (host, port).
fn parse_host_port(s: &str) -> Result<(String, u16), String> {
    if let Some(rest) = s.strip_prefix('[') {
        let (ipv6, port_str) = rest
            .split_once("]:")
            .ok_or_else(|| format!("Invalid IPv6 address format: {}", s))?;
        let port = port_str
            .parse::<u16>()
            .map_err(|_| format!("Invalid port in: {}", s))?;
        Ok((ipv6.to_string(), port))
    } else if let Some((h, p)) = s.rsplit_once(':') {
        // Avoid splitting IPv6 without brackets (e.g. "::1:8080" would split at the wrong colon)
        // Count colons — IPv6 has 2-7, IPv4/hostname has 0-1
        let colon_count = s.chars().filter(|&c| c == ':').count();
        if colon_count > 1 {
            // Assume it's an IPv6 address without a port
            Ok((s.to_string(), DEFAULT_PORT))
        } else {
            let port = p
                .parse::<u16>()
                .map_err(|_| format!("Invalid port in: {}", s))?;
            Ok((h.to_string(), port))
        }
    } else {
        Ok((s.to_string(), DEFAULT_PORT))
    }
}

#[derive(Parser)]
#[command(name = "aetherctl", about = "CLI for the Aether MQTT capture proxy")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show proxy health and aggregate stats
    Status,
    /// Query events from SQLite storage
    Events(EventsArgs),
    /// Search events by text
    Search(SearchArgs),
    /// List known topics
    Topics,
    /// Manage recording sessions
    Sessions(SessionsArgs),
    /// Replay exported MQTT traffic to a broker
    Replay(ReplayArgs),
}

// ── Events ──────────────────────────────────────────────────────────────

#[derive(clap::Args)]
struct EventsArgs {
    #[command(subcommand)]
    sub: EventsSub,
}

#[derive(Subcommand)]
enum EventsSub {
    /// Query stored events (requires SQLite)
    Query {
        /// Filter by topic pattern
        #[arg(long)]
        topic: Option<String>,
        /// Filter by event kind (Mqtt, Connection, Error, etc.)
        #[arg(long)]
        kind: Option<String>,
        /// Max events to return
        #[arg(long, default_value = "50")]
        limit: u32,
    },
}

fn cmd_events(args: EventsArgs) -> Result<(), String> {
    match args.sub {
        EventsSub::Query { topic, kind, limit } => {
            let client = get_client()?;
            let mut params = vec![("limit", limit.to_string())];
            if let Some(ref t) = topic {
                params.push(("topic", t.clone()));
            }
            if let Some(ref k) = kind {
                params.push(("kind", k.clone()));
            }
            let qs: Vec<String> = params.iter().map(|(k, v)| format!("{}={}", k, v)).collect();
            let path = format!("/api/events?{}", qs.join("&"));
            let resp = client.get(&path)?;
            if resp.status != 200 {
                return Err(format!("HTTP {}: {}", resp.status, resp.body));
            }
            // Pretty-print the JSON array
            let parsed: serde_json::Value =
                serde_json::from_str(&resp.body).map_err(|e| format!("Parse error: {}", e))?;
            println!("{}", serde_json::to_string_pretty(&parsed).unwrap());
        }
    }
    Ok(())
}

// ── Search ──────────────────────────────────────────────────────────────

#[derive(clap::Args)]
struct SearchArgs {
    /// Search query text
    query: String,
}

fn cmd_search(args: SearchArgs) -> Result<(), String> {
    let client = get_client()?;
    let path = format!("/api/search?q={}", url_encode(&args.query));
    let resp = client.get(&path)?;
    if resp.status != 200 {
        return Err(format!("HTTP {}: {}", resp.status, resp.body));
    }
    let parsed: serde_json::Value =
        serde_json::from_str(&resp.body).map_err(|e| format!("Parse error: {}", e))?;
    println!("{}", serde_json::to_string_pretty(&parsed).unwrap());
    Ok(())
}

// ── Topics ──────────────────────────────────────────────────────────────

fn cmd_topics() -> Result<(), String> {
    let client = get_client()?;
    let resp = client.get("/api/topics")?;
    if resp.status != 200 {
        return Err(format!("HTTP {}: {}", resp.status, resp.body));
    }
    let parsed: serde_json::Value =
        serde_json::from_str(&resp.body).map_err(|e| format!("Parse error: {}", e))?;
    println!("{}", serde_json::to_string_pretty(&parsed).unwrap());
    Ok(())
}

// ── Sessions ────────────────────────────────────────────────────────────

#[derive(clap::Args)]
struct SessionsArgs {
    #[command(subcommand)]
    sub: SessionsSub,
}

#[derive(Subcommand)]
enum SessionsSub {
    /// List all sessions
    List,
    /// Create a new session
    Create {
        /// Session name
        name: String,
        /// Optional description
        #[arg(long)]
        description: Option<String>,
        /// Comma-separated tags
        #[arg(long)]
        tags: Option<String>,
    },
    /// Start recording a session
    Start {
        /// Session ID
        id: i64,
    },
    /// Stop the currently active session
    Stop,
    /// Export session events as JSONL, CSV, or PCAP
    Export {
        /// Session ID
        id: i64,
        /// Output format (jsonl, csv, or pcap)
        #[arg(long, default_value = "jsonl")]
        format: String,
    },
    /// Delete a session (events are preserved)
    Delete {
        /// Session ID
        id: i64,
        /// Skip confirmation prompt
        #[arg(long)]
        yes: bool,
    },
    /// Diff two sessions by topic
    Diff {
        /// First session ID
        id1: i64,
        /// Second session ID
        id2: i64,
        /// Filter to specific topic pattern
        #[arg(long)]
        topic: Option<String>,
    },
}

fn cmd_sessions(args: SessionsArgs) -> Result<(), String> {
    match args.sub {
        SessionsSub::List => {
            let resp = get_client()?.get("/api/sessions")?;
            print_response(&resp)?;
        }
        SessionsSub::Create {
            name,
            description,
            tags,
        } => {
            let tags_vec: Vec<String> = tags
                .map(|t| t.split(',').map(|s| s.trim().to_string()).collect())
                .unwrap_or_default();
            let body = serde_json::json!({
                "name": name,
                "description": description,
                "tags": tags_vec,
            })
            .to_string();
            let resp = get_client()?.post("/api/sessions", Some(&body))?;
            print_response(&resp)?;
        }
        SessionsSub::Start { id } => {
            let resp = get_client()?.post(&format!("/api/sessions/{}/start", id), None)?;
            print_response(&resp)?;
        }
        SessionsSub::Stop => {
            let resp = get_client()?.post("/api/sessions/stop", None)?;
            print_response(&resp)?;
        }
        SessionsSub::Export { id, format } => {
            let client = get_client()?;
            let path = format!("/api/sessions/{}/export?format={}", id, format);
            let resp = client.get(&path)?;
            if resp.status != 200 {
                return Err(format!("HTTP {}: {}", resp.status, resp.body));
            }
            // CSV/JSONL output goes straight to stdout
            println!("{}", resp.body);
        }
        SessionsSub::Delete { id, yes } => {
            if !yes {
                use std::io::IsTerminal;
                if !std::io::stdin().is_terminal() {
                    return Err(
                        "Refusing to delete without --yes on non-interactive terminal".into(),
                    );
                }
                print!("Delete session {}? [y/N] ", id);
                let mut input = String::new();
                std::io::stdin().read_line(&mut input).ok();
                if input.trim().to_lowercase() != "y" {
                    return Err("Cancelled".into());
                }
            }
            let resp = get_client()?.delete(&format!("/api/sessions/{}", id))?;
            print_response(&resp)?;
        }
        SessionsSub::Diff { id1, id2, topic } => cmd_sessions_diff(id1, id2, topic)?,
    }
    Ok(())
}

// ── Sessions Diff ───────────────────────────────────────────────────────

fn cmd_sessions_diff(id1: i64, id2: i64, topic_filter: Option<String>) -> Result<(), String> {
    let client = get_client()?;

    // Fetch session metadata
    let s1 = client.get(&format!("/api/sessions/{}", id1))?;
    if s1.status != 200 {
        return Err(format!("Session {} not found: HTTP {}", id1, s1.status));
    }
    let s2 = client.get(&format!("/api/sessions/{}", id2))?;
    if s2.status != 200 {
        return Err(format!("Session {} not found: HTTP {}", id2, s2.status));
    }

    let s1_json: serde_json::Value =
        serde_json::from_str(&s1.body).map_err(|e| format!("Parse error: {}", e))?;
    let s2_json: serde_json::Value =
        serde_json::from_str(&s2.body).map_err(|e| format!("Parse error: {}", e))?;

    let name1 = s1_json.get("name").and_then(|v| v.as_str()).unwrap_or("?");
    let name2 = s2_json.get("name").and_then(|v| v.as_str()).unwrap_or("?");
    let count1 = s1_json
        .get("event_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let count2 = s2_json
        .get("event_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);

    // Build topic -> count maps from events
    let topics1 = fetch_topic_counts(&client, id1, topic_filter.as_deref())?;
    let topics2 = fetch_topic_counts(&client, id2, topic_filter.as_deref())?;

    // Compute diff categories
    let mut only_in_1: Vec<&String> = topics1
        .keys()
        .filter(|t| !topics2.contains_key(*t))
        .collect();
    let mut only_in_2: Vec<&String> = topics2
        .keys()
        .filter(|t| !topics1.contains_key(*t))
        .collect();
    only_in_1.sort();
    only_in_2.sort();

    let mut changed: Vec<(&String, i64, i64)> = topics1
        .iter()
        .filter_map(|(t, c1)| {
            let c2 = topics2.get(t)?;
            if c1 != c2 {
                Some((t, *c1, *c2))
            } else {
                None
            }
        })
        .collect();
    changed.sort_by_key(|(t, _, _)| *t);

    let common_same = topics1
        .iter()
        .filter(|(t, c1)| topics2.get(*t).is_some_and(|c2| **c1 == *c2))
        .count();

    // Print diff report
    println!("=== Session Diff ===\n");
    println!("Session 1: #{} \"{}\" ({} events)", id1, name1, count1);
    println!("Session 2: #{} \"{}\" ({} events)", id2, name2, count2);
    if let Some(ref f) = topic_filter {
        println!("Topic filter: {}", f);
    }
    println!();

    println!("--- Topics only in session 1 ({}): ---", only_in_1.len());
    for t in &only_in_1 {
        let c = topics1.get(*t).unwrap();
        println!("  + {} ({} events)", t, c);
    }
    if only_in_1.is_empty() {
        println!("  (none)");
    }
    println!();

    println!("--- Topics only in session 2 ({}): ---", only_in_2.len());
    for t in &only_in_2 {
        let c = topics2.get(*t).unwrap();
        println!("  - {} ({} events)", t, c);
    }
    if only_in_2.is_empty() {
        println!("  (none)");
    }
    println!();

    println!(
        "--- Topics with different event counts ({}): ---",
        changed.len()
    );
    for (t, c1, c2) in &changed {
        let delta = c2 - c1;
        let arrow = if delta > 0 { "▲" } else { "▼" };
        println!("  {} {} → {} {} ({}", arrow, c1, c2, t, delta.abs());
    }
    if changed.is_empty() {
        println!("  (none)");
    }
    println!();

    println!("--- Topics identical in both sessions: {} ---", common_same);
    println!(
        "Total distinct topics: {} (session 1) vs {} (session 2)",
        topics1.len(),
        topics2.len()
    );

    Ok(())
}

/// Fetch all events for a session and build a topic -> count map.
fn fetch_topic_counts(
    client: &Client,
    session_id: i64,
    topic_filter: Option<&str>,
) -> Result<std::collections::HashMap<String, i64>, String> {
    let mut counts: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    let mut offset: u32 = 0;
    let limit: u32 = 10000;

    loop {
        let path = if let Some(t) = topic_filter {
            format!(
                "/api/events?session_id={}&limit={}&offset={}&topic={}",
                session_id,
                limit,
                offset,
                url_encode(t)
            )
        } else {
            format!(
                "/api/events?session_id={}&limit={}&offset={}",
                session_id, limit, offset
            )
        };
        let resp = client.get(&path)?;
        if resp.status != 200 {
            return Err(format!(
                "HTTP {} querying events for session {}",
                resp.status, session_id
            ));
        }
        let parsed: serde_json::Value =
            serde_json::from_str(&resp.body).map_err(|e| format!("Parse error: {}", e))?;

        let events = parsed
            .get("events")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "Invalid response: missing events array".to_string())?;

        if events.is_empty() {
            break;
        }

        for ev in events {
            if let Some(topic) = ev.get("topic").and_then(|v| v.as_str()) {
                *counts.entry(topic.to_string()).or_insert(0) += 1;
            }
        }

        let total = parsed.get("total").and_then(|v| v.as_i64()).unwrap_or(0);
        offset += events.len() as u32;
        if offset as i64 >= total {
            break;
        }
    }

    Ok(counts)
}

// ── Replay ──────────────────────────────────────────────────────────────

#[derive(clap::Args)]
struct ReplayArgs {
    /// Path to session export file (JSONL format)
    file: String,
    /// Target MQTT broker host
    #[arg(long, default_value = "localhost")]
    host: String,
    /// Target MQTT broker port
    #[arg(long, default_value_t = 1883)]
    port: u16,
    /// Client ID for the replay connection
    #[arg(long, default_value = "aetherctl-replay")]
    client_id: String,
    /// Preserve original inter-message timing
    #[arg(long)]
    timing: bool,
    /// Filter to specific topic (MQTT wildcards supported)
    #[arg(long)]
    topic: Option<String>,
    /// Limit number of messages to replay
    #[arg(long)]
    limit: Option<usize>,
}

fn cmd_replay(args: ReplayArgs) -> Result<(), String> {
    let data = std::fs::read_to_string(&args.file)
        .map_err(|e| format!("Cannot read {}: {}", args.file, e))?;

    let to_replay: Vec<mqtt::ReplayMessage> = data
        .lines()
        .filter_map(|line| {
            let ev: serde_json::Value = serde_json::from_str(line).ok()?;
            let kind = ev.get("kind")?;
            // Only MQTT events
            kind.get("Mqtt")?;
            let mqtt = &kind["Mqtt"];
            let packet_type = mqtt.get("packet_type")?.as_str()?;
            if packet_type != "PUBLISH" {
                return None;
            }
            let topic = mqtt.get("topic")?.as_str()?.to_string();
            // Topic filter
            if let Some(ref filter) = args.topic {
                if !topic_matches(filter, &topic) {
                    return None;
                }
            }
            let ts_ns = ev.get("timestamp")?.as_u64()?;
            let payload = mqtt
                .get("payload")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let qos = mqtt.get("qos").and_then(|v| v.as_u64()).map(|q| q as u8);
            Some(mqtt::ReplayMessage {
                ts_ns,
                topic,
                payload,
                qos,
            })
        })
        .collect();

    if to_replay.is_empty() {
        return Err("No PUBLISH messages found in export file".into());
    }

    let total = to_replay.len();
    let to_replay = if let Some(limit) = args.limit {
        to_replay.into_iter().take(limit).collect::<Vec<_>>()
    } else {
        to_replay
    };

    eprintln!(
        "Replaying {} of {} PUBLISH messages to {}:{}",
        to_replay.len(),
        total,
        args.host,
        args.port
    );
    if args.timing {
        eprintln!("Timing preservation: ON");
    }

    let published = mqtt::replay_messages(
        &args.host,
        args.port,
        &args.client_id,
        &to_replay,
        args.timing,
    )?;

    eprintln!("Replayed {} messages successfully", published);
    Ok(())
}

/// Simple MQTT wildcard match. `+` matches one level, `#` matches any suffix.
fn topic_matches(pattern: &str, topic: &str) -> bool {
    let pat_segments: Vec<&str> = pattern.split('/').collect();
    let topic_segments: Vec<&str> = topic.split('/').collect();

    for (i, pat) in pat_segments.iter().enumerate() {
        if *pat == "#" {
            return true;
        }
        if *pat == "+" {
            if i >= topic_segments.len() {
                return false;
            }
            continue;
        }
        if i >= topic_segments.len() || *pat != topic_segments[i] {
            return false;
        }
    }
    pat_segments.len() == topic_segments.len()
}

// ── Status ──────────────────────────────────────────────────────────────

fn cmd_status() -> Result<(), String> {
    let client = get_client()?;
    let health = client.get("/api/health")?;
    println!("Health: {}", health.body);

    let stats = client.get("/api/stats")?;
    if stats.status == 200 {
        let parsed: serde_json::Value =
            serde_json::from_str(&stats.body).map_err(|e| format!("Parse error: {}", e))?;
        println!("Stats:  {}", serde_json::to_string_pretty(&parsed).unwrap());
    } else {
        println!("Stats:  (unavailable — {} {})", stats.status, stats.body);
    }
    Ok(())
}

// ── Helpers ─────────────────────────────────────────────────────────────

fn print_response(resp: &http::Response) -> Result<(), String> {
    if resp.status >= 200 && resp.status < 300 {
        let parsed: serde_json::Value =
            serde_json::from_str(&resp.body).map_err(|e| format!("Parse error: {}", e))?;
        println!("{}", serde_json::to_string_pretty(&parsed).unwrap());
    } else {
        eprintln!("Error (HTTP {}): {}", resp.status, resp.body);
    }
    Ok(())
}

fn url_encode(s: &str) -> String {
    let mut out = String::new();
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b' ' => out.push('+'),
            b'+' => out.push_str("%2B"),
            _ => {
                out.push('%');
                out.push_str(&format!("{:02X}", byte));
            }
        }
    }
    out
}

fn main() {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Status => cmd_status(),
        Command::Events(args) => cmd_events(args),
        Command::Search(args) => cmd_search(args),
        Command::Topics => cmd_topics(),
        Command::Sessions(args) => cmd_sessions(args),
        Command::Replay(args) => cmd_replay(args),
    };
    if let Err(e) = result {
        eprintln!("Error: {}", e);
        std::process::exit(1);
    }
}
