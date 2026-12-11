#![no_main]

use aether::proxy::protocol::{ProtocolVersion, UnifiedPacket};
use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Fuzz UnifiedPacket::parse_with_scratch against both protocol versions.
    // The invariant: arbitrary bytes must never cause a panic.

    if data.is_empty() {
        return;
    }

    let buf = BytesMut::from(data);

    // MQTT 3.1.1 path
    let mut scratch = BytesMut::new();
    let _ = UnifiedPacket::parse_with_scratch(&buf, ProtocolVersion::V311, &mut scratch);

    // MQTT 5.0 path
    let mut scratch = BytesMut::new();
    let _ = UnifiedPacket::parse_with_scratch(&buf, ProtocolVersion::V5, &mut scratch);
});
