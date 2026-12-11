#![no_main]

use aether::config::Config;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Fuzz YAML config deserialization.
    // The invariant: arbitrary bytes must never panic when deserialized as Config YAML.
    //
    // Config files are supplied by users via --config flag and could contain
    // deeply nested structures, YAML aliases, anchors, or other edge cases.

    if data.is_empty() {
        return;
    }

    // serde_yaml_ng::from_str on arbitrary bytes — should never panic
    let _ = serde_yaml_ng::from_str::<Config>(&String::from_utf8_lossy(data));

    // Also test from_slice (bytes directly)
    let _ = serde_yaml_ng::from_slice::<Config>(data);
});
