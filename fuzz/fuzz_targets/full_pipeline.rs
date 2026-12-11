#![no_main]

use aether::proxy::protocol::UnifiedPacket;
use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Full pipeline: version detection → parse → extract all properties.
    // All property accessors must never panic on a successfully parsed packet.

    if data.is_empty() {
        return;
    }

    let buf = BytesMut::from(data);

    // Auto-detect version and parse
    let Ok((packet, _version)) = UnifiedPacket::parse_auto(&buf) else {
        return;
    };

    // Exercise every property accessor without panicking
    let _ = packet.packet_type_str();
    let _ = packet.is_publish();
    let _ = packet.topic_ref();
    let _ = packet.qos();
    let _ = packet.payload_ref();
    let _ = packet.payload_len();
    let _ = packet.payload();
    let _ = packet.client_id_ref();
    let _ = packet.user_properties();
    let _ = packet.content_type();
    let _ = packet.response_topic();
    let _ = packet.correlation_data();
    let _ = packet.reason_info();
});
