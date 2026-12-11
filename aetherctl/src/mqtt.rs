//! Minimal MQTT 3.1.1 publisher for traffic replay.
//!
//! Connects to a broker, sends CONNECT, waits for CONNACK, publishes messages,
//! then sends DISCONNECT. QoS 0 only — fire-and-forget publish.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Replay a set of MQTT PUBLISH messages to a broker.
pub fn replay_messages(
    host: &str,
    port: u16,
    client_id: &str,
    messages: &[ReplayMessage],
    timing: bool,
) -> Result<usize, String> {
    let addr = format!("{}:{}", host, port);
    let mut stream = TcpStream::connect_timeout(
        &addr
            .parse()
            .map_err(|e| format!("Invalid address: {}", e))?,
        Duration::from_secs(5),
    )
    .map_err(|e| format!("Connect failed: {}", e))?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();

    // CONNECT
    let connect = encode_connect(client_id);
    stream
        .write_all(&connect)
        .map_err(|e| format!("Write CONNECT failed: {}", e))?;

    // Read CONNACK
    let mut connack = [0u8; 4];
    stream
        .read_exact(&mut connack)
        .map_err(|e| format!("Read CONNACK failed: {}", e))?;
    if connack[0] != 0x20 || connack[3] != 0x00 {
        return Err(format!(
            "Unexpected CONNACK: {:02x} {:02x} {:02x} {:02x}",
            connack[0], connack[1], connack[2], connack[3]
        ));
    }

    let mut published = 0usize;
    let mut prev_ts: Option<u64> = None;
    for msg in messages {
        if timing {
            if let Some(prev_ns) = prev_ts {
                let gap_ns = msg.ts_ns.saturating_sub(prev_ns);
                if gap_ns > 0 {
                    std::thread::sleep(Duration::from_nanos(gap_ns));
                }
            }
            prev_ts = Some(msg.ts_ns);
        }

        let publish = encode_publish(&msg.topic, &msg.payload, msg.qos);
        stream
            .write_all(&publish)
            .map_err(|e| format!("Write PUBLISH failed: {}", e))?;
        published += 1;
    }

    // DISCONNECT
    let _ = stream.write_all(&[0xE0, 0x00]);

    Ok(published)
}

fn encode_connect(client_id: &str) -> Vec<u8> {
    let protocol_name = b"MQTT";
    let protocol_level: u8 = 4; // MQTT 3.1.1
    let flags: u8 = 0x02; // Clean session

    let keep_alive: u16 = 60;
    let id_bytes = client_id.as_bytes();
    let variable_len = 2 + protocol_name.len() + 1 + 1 + 2 + 2 + id_bytes.len();
    let mut pkt = Vec::with_capacity(2 + variable_len);

    // Fixed header
    pkt.push(0x10); // CONNECT
    pkt.extend_from_slice(&encode_remaining_length(variable_len));
    // Variable header
    pkt.extend_from_slice(&(protocol_name.len() as u16).to_be_bytes());
    pkt.extend_from_slice(protocol_name);
    pkt.push(protocol_level);
    pkt.push(flags);
    pkt.extend_from_slice(&keep_alive.to_be_bytes());
    // Payload: client ID
    pkt.extend_from_slice(&(id_bytes.len() as u16).to_be_bytes());
    pkt.extend_from_slice(id_bytes);

    pkt
}

fn encode_publish(topic: &str, payload: &str, qos: Option<u8>) -> Vec<u8> {
    let qos = qos.unwrap_or(0);
    let topic_bytes = topic.as_bytes();
    let payload_bytes = payload.as_bytes();
    let variable_len = 2 + topic_bytes.len() + if qos > 0 { 2 } else { 0 } + payload_bytes.len();
    let mut pkt = Vec::with_capacity(2 + variable_len);

    // Fixed header
    let header_byte = 0x30 | (qos << 1);
    pkt.push(header_byte);
    pkt.extend_from_slice(&encode_remaining_length(variable_len));
    // Variable header: topic
    pkt.extend_from_slice(&(topic_bytes.len() as u16).to_be_bytes());
    pkt.extend_from_slice(topic_bytes);
    // Packet identifier for QoS > 0
    if qos > 0 {
        pkt.extend_from_slice(&1u16.to_be_bytes()); // packet id = 1
    }
    // Payload
    pkt.extend_from_slice(payload_bytes);

    pkt
}

fn encode_remaining_length(len: usize) -> Vec<u8> {
    let mut encoded = Vec::new();
    let mut remaining = len;
    loop {
        let mut byte = (remaining % 128) as u8;
        remaining /= 128;
        if remaining > 0 {
            byte |= 0x80;
        }
        encoded.push(byte);
        if remaining == 0 {
            break;
        }
    }
    encoded
}

pub struct ReplayMessage {
    pub ts_ns: u64,
    pub topic: String,
    pub payload: String,
    pub qos: Option<u8>,
}
