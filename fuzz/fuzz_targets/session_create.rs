#![no_main]

use aether::session::SessionCreateRequest;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Fuzz SessionCreateRequest JSON deserialization.
    // The invariant: arbitrary bytes must never panic when deserialized via serde_json.
    //
    // This endpoint receives POST bodies to /api/sessions from the network.
    // Fields: name (String), description (Option<String>), tags (Option<Vec<String>>).

    if data.is_empty() {
        return;
    }

    // serde_json::from_str with arbitrary bytes — should never panic
    let _ = serde_json::from_str::<SessionCreateRequest>(&String::from_utf8_lossy(data));

    // serde_json::from_slice directly from raw bytes
    let _ = serde_json::from_slice::<SessionCreateRequest>(data);
});
