#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Mirror of decode_remaining_length from src/proxy/protocol.rs.
    // The invariant: arbitrary bytes must never panic (no multiply overflow).
    let mut multiplier: u32 = 1;
    let mut value: u32 = 0;
    let mut pos = 0;

    loop {
        if pos >= data.len() {
            break;
        }

        let byte = data[pos] as u32;
        value = value.saturating_add((byte & 0x7F) * multiplier);
        pos += 1;

        if byte & 0x80 == 0 {
            break;
        }

        // Reject if we already consumed 4 continuation bytes (max multiplier reached)
        if multiplier >= 128 * 128 * 128 {
            break;
        }
        multiplier *= 128;
    }
});
