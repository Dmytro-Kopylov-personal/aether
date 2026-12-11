# Optimization History

> **Historical document.** Numbers below are from the pre-pivot benchmark runs.
> See the README for current end-to-end results and
> [Performance Benchmarking](PERFORMANCE_BENCHMARKING.md) for how to reproduce them.

The Aether MQTT proxy's performance journey — from ~35k msg/s initial throughput to ~95k msg/s at ~13% overhead.

## Phases

### Phase 1-2: Foundation
- Channel-based I/O (lock-free read/write tasks)
- Eliminated mutex contention on the read path
- **Result:** ~35k → ~43k msg/s

### Phase 3: Channel Forwarding
- Full channel-based MQTT packet forwarding
- Dedicated sequencer task with `tokio::spawn`
- **Result:** +65.7% improvement, ~75k msg/s

### Phase 4: Lock-Free Stats
- Replaced `RwLock<Stats>` with atomic counters + `ArcSwap`
- Buffer reuse and zero-copy inspection path
- **Result:** ~75k → ~80k msg/s

### Phase 5: Send Optimization
- `tokio::io::AsyncWriteExt::write_raw` for zero-copy sends
- Lock-free write sender cache (avoids lock per write)
- `BLAKE3` for fast flow hashing (replaced SHA-256)
- Bounded channels to prevent memory blowout
- **Result:** ~80k → ~95k msg/s (13% overhead vs direct broker at ~109k)

### WebSocket Transport
- Lazy MessagePack encoding (skip if no clients connected)
- Buffer expansion: 1k → 10k event capacity
- **Result:** +36.8%, now faster than file transport

### Adaptive Packet Batching (Abandoned)
- Attempted dynamic batch sizing based on channel load
- **Result:** -18% to -49% regression vs fixed batching
- **Decision:** Disabled by default, kept as experimental flag

## Performance Timeline

| Milestone | Throughput | Overhead |
|-----------|-----------|----------|
| Initial | ~35k msg/s | ~74% |
| Phase 3 (channel seq) | ~75k msg/s | ~40% |
| Phase 4 (lock-free) | ~80k msg/s | ~28% |
| Phase 5 (send opt) | ~95k msg/s | ~13% |
| **Current** | **~95k msg/s** | **~13%** |

Baseline (direct broker, no proxy): ~109k msg/s.

## Lessons

1. Lock-free designs dominate — mutex contention was the #1 bottleneck
2. Fixed batching is more predictable and faster than adaptive
3. Lazy evaluation (WebSocket encoding) turns overhead into zero-cost when idle
4. Channel-based architecture eliminates backpressure cascades
5. Zero-copy send (`write_raw`) is the single largest win in Phase 5
