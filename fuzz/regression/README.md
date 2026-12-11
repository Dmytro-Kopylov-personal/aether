# Fuzz regression inputs

Each file in this directory is a crash reproducer found by the fuzzer and
subsequently fixed. Keep these to prevent regressions.

## remaining_length_overflow.bin

- **Found:** 2026-05-30, `remaining_length` fuzz target (30s run)
- **Input:** `[0xFF, 0xFF, 0xFF, 0xFF, 0xFF]`
- **Bug:** Multiply overflow in MQTT remaining-length decoder
- **Root cause:** `multiplier *= 128` executed *before* the guard check;
  the 5th continuation byte set multiplier = 128⁴ = 268,435,456, which
  overflows `u32` in debug builds.
- **Files fixed:**
  - `src/proxy/protocol.rs` — `decode_remaining_length`
  - `src/proxy/connection.rs` — `read_packet_into`
  - `src/proxy/forwarder.rs` — `read_complete_packet_into`
- **Reproduce:**
  ```
  cargo +nightly fuzz run remaining_length fuzz/regression/remaining_length_overflow.bin
  ```
