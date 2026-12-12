//! PCAP export for Wireshark analysis.
//!
//! Wraps MQTT packets in minimal Ethernet/IPv4/TCP headers so Wireshark
//! can dissect them natively. Checksums are left at zero — Wireshark
//! will flag them but still decode the MQTT layer.

use crate::storage::EventRow;

const CLIENT_IP: [u8; 4] = [10, 0, 0, 1];
const SERVER_IP: [u8; 4] = [10, 0, 0, 2];
const CLIENT_PORT: u16 = 42163;
const SERVER_PORT: u16 = 1883;
/// Write a list of events as a PCAP file (libpcap format, Ethernet link type).
pub fn events_to_pcap(events: &[EventRow]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(events.len() * 256);

    // Global header
    buf.extend_from_slice(&pcap_global_header());

    // Track TCP state per direction
    let mut client_seq: u32 = 0;
    let mut server_seq: u32 = 0;

    // Sort by timestamp
    let mut sorted: Vec<&EventRow> = events.iter().filter(|e| e.payload.is_some()).collect();
    sorted.sort_by_key(|e| e.timestamp_ns);

    for ev in sorted {
        let payload = match &ev.payload {
            Some(p) => p,
            None => continue,
        };
        let payload_bytes = payload.as_bytes();
        if payload_bytes.is_empty() {
            continue;
        }

        let is_inbound = ev.direction.eq_ignore_ascii_case("inbound");
        let (src_ip, dst_ip, src_port, dst_port, seq, ack) = if is_inbound {
            (
                SERVER_IP,
                CLIENT_IP,
                SERVER_PORT,
                CLIENT_PORT,
                &mut server_seq,
                &mut client_seq,
            )
        } else {
            (
                CLIENT_IP,
                SERVER_IP,
                CLIENT_PORT,
                SERVER_PORT,
                &mut client_seq,
                &mut server_seq,
            )
        };

        let ts = ev.timestamp_ns;
        let ts_sec = (ts / 1_000_000_000) as u32;
        let ts_usec = ((ts % 1_000_000_000) / 1000) as u32;

        // Fragment large payloads at standard Ethernet TCP MSS (1460 B) so IPv4
        // total_len (u16) never truncates or overflows.
        const TCP_MSS: usize = 1460;
        for chunk in payload_bytes.chunks(TCP_MSS) {
            let tcp_data = build_tcp_packet(src_port, dst_port, *seq, *ack, chunk);
            let ip_data = build_ipv4_header(src_ip, dst_ip, tcp_data.len() as u16);
            let eth_data = build_ethernet_header();

            let packet_len = eth_data.len() + ip_data.len() + tcp_data.len();
            buf.extend_from_slice(&pcap_packet_header(ts_sec, ts_usec, packet_len as u32));
            buf.extend_from_slice(&eth_data);
            buf.extend_from_slice(&ip_data);
            buf.extend_from_slice(&tcp_data);

            *seq = seq.wrapping_add(chunk.len() as u32);
        }
    }

    buf
}

fn pcap_global_header() -> [u8; 24] {
    let mut hdr = [0u8; 24];
    // Magic: 0xa1b2c3d4 (native byte order — libpcap)
    hdr[0..4].copy_from_slice(&0xa1b2c3d4u32.to_ne_bytes());
    // Version major: 2
    hdr[4..6].copy_from_slice(&2u16.to_ne_bytes());
    // Version minor: 4
    hdr[6..8].copy_from_slice(&4u16.to_ne_bytes());
    // Thiszone: 0
    // Sigfigs: 0
    // Snaplen: 65535
    hdr[16..20].copy_from_slice(&65535u32.to_ne_bytes());
    // Network: 1 (Ethernet)
    hdr[20..24].copy_from_slice(&1u32.to_ne_bytes());
    hdr
}

fn pcap_packet_header(ts_sec: u32, ts_usec: u32, len: u32) -> [u8; 16] {
    let mut hdr = [0u8; 16];
    hdr[0..4].copy_from_slice(&ts_sec.to_ne_bytes());
    hdr[4..8].copy_from_slice(&ts_usec.to_ne_bytes());
    hdr[8..12].copy_from_slice(&len.to_ne_bytes());
    hdr[12..16].copy_from_slice(&len.to_ne_bytes());
    hdr
}

fn build_ethernet_header() -> [u8; 14] {
    let mut eth = [0u8; 14];
    // Destination MAC: 00:01:02:03:04:05
    eth[0..6].copy_from_slice(&[0x00, 0x01, 0x02, 0x03, 0x04, 0x05]);
    // Source MAC: 00:06:07:08:09:0a
    eth[6..12].copy_from_slice(&[0x00, 0x06, 0x07, 0x08, 0x09, 0x0a]);
    // EtherType: 0x0800 (IPv4) — network byte order
    eth[12..14].copy_from_slice(&[0x08, 0x00]);
    eth
}

fn build_ipv4_header(src: [u8; 4], dst: [u8; 4], total_len: u16) -> [u8; 20] {
    let mut ip = [0u8; 20];
    // Version 4 + IHL 5 = 0x45
    ip[0] = 0x45;
    // DSCP/ECN: 0
    // Total length (network byte order)
    let total = 20 + total_len;
    ip[2..4].copy_from_slice(&total.to_be_bytes());
    // Identification: 0x0001
    ip[4..6].copy_from_slice(&1u16.to_be_bytes());
    // Flags (0) + Fragment offset (0)
    // TTL: 64
    ip[8] = 64;
    // Protocol: 6 (TCP)
    ip[9] = 6;
    // Header checksum: 0 (Wireshark will flag it)
    ip[10..12].copy_from_slice(&[0, 0]);
    // Source IP
    ip[12..16].copy_from_slice(&src);
    // Destination IP
    ip[16..20].copy_from_slice(&dst);
    ip
}

fn build_tcp_packet(src_port: u16, dst_port: u16, seq: u32, ack: u32, payload: &[u8]) -> Vec<u8> {
    let data_offset = 5u8; // 5 × 4 = 20 bytes, no TCP options
    let mut pkt = Vec::with_capacity(20 + payload.len());
    // Source port
    pkt.extend_from_slice(&src_port.to_be_bytes());
    // Destination port
    pkt.extend_from_slice(&dst_port.to_be_bytes());
    // Sequence number
    pkt.extend_from_slice(&seq.to_be_bytes());
    // Acknowledgement number
    pkt.extend_from_slice(&ack.to_be_bytes());
    // Data offset (4 bits) + reserved (3 bits) + flags (9 bits)
    // Flags: PSH+ACK = 0x018
    let flags: u16 = ((data_offset as u16) << 12) | 0x018;
    pkt.extend_from_slice(&flags.to_be_bytes());
    // Window size: 65535
    pkt.extend_from_slice(&65535u16.to_be_bytes());
    // Checksum: 0
    pkt.extend_from_slice(&[0u8, 0]);
    // Urgent pointer: 0
    pkt.extend_from_slice(&[0u8, 0]);
    // Payload
    pkt.extend_from_slice(payload);
    pkt
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_events_produces_pcap_header() {
        let pcap = events_to_pcap(&[]);
        // Just the 24-byte global header
        assert_eq!(pcap.len(), 24);
        // Check magic number
        assert_eq!(&pcap[0..4], &0xa1b2c3d4u32.to_ne_bytes());
        // Check Ethernet link type
        assert_eq!(&pcap[20..24], &1u32.to_ne_bytes());
    }

    #[test]
    fn test_single_event_produces_packet() {
        let ev = EventRow {
            id: 1,
            timestamp_ns: 1_700_000_000_000_000_000,
            connection_id: "test".into(),
            direction: "Inbound".into(),
            kind_type: "Mqtt".into(),
            packet_type: Some("PUBLISH".into()),
            topic: Some("test/topic".into()),
            qos: Some(0),
            payload_len: Some(5),
            payload: Some("hello".into()),
            session_id: None,
        };
        let pcap = events_to_pcap(&[ev]);
        // Global header (24) + packet header (16) + eth (14) + ip (20) + tcp (20) + payload (5)
        assert_eq!(pcap.len(), 24 + 16 + 14 + 20 + 20 + 5);
        // Packet header: ts_sec
        let ts_sec = u32::from_ne_bytes([pcap[24], pcap[25], pcap[26], pcap[27]]);
        assert!(ts_sec > 0);
        // Check Ethernet + IP framing exists at right offsets
        // After global (24) + packet header (16) = 40
        // Ethernet: 14 bytes (indices 40-53), EtherType at 52-53
        assert_eq!(&pcap[52..54], &[0x08, 0x00]); // EtherType IPv4
                                                  // IPv4: 20 bytes starting at index 54
        assert_eq!(pcap[54], 0x45); // IPv4 version + IHL
        assert_eq!(pcap[63], 6); // Protocol TCP
                                 // TCP: 20 bytes starting at index 74
        let dst_port = u16::from_be_bytes([pcap[76], pcap[77]]);
        assert_eq!(dst_port, CLIENT_PORT);
        // Payload at index 94
        assert_eq!(&pcap[94..99], b"hello");
    }

    #[test]
    fn test_large_payload_fragments_without_overflow() {
        let ev = EventRow {
            id: 2,
            timestamp_ns: 1_700_000_000_000_000_000,
            connection_id: "test".into(),
            direction: "inbound".into(),
            kind_type: "Mqtt".into(),
            packet_type: Some("PUBLISH".into()),
            topic: Some("big/topic".into()),
            qos: Some(0),
            payload_len: Some(100_000),
            payload: Some("A".repeat(100_000)),
            session_id: None,
        };
        let pcap = events_to_pcap(&[ev]);
        // 100_000 bytes / 1460 MSS = 69 segments
        assert!(pcap.len() > 100_000);
    }
}
