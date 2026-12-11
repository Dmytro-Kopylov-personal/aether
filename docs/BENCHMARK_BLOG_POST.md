# How We Got MQTT Proxy Overhead Under 15% with Zero-Copy Rust

> **Historical document.** Numbers below are from the original benchmark run.
> See [Performance Benchmarking](internal/PERFORMANCE_BENCHMARKING.md) for how to
> reproduce, and the README for current results.

*A deep dive into the architecture decisions that pushed Aether from "slow Rust proxy" to
95k msg/s — only 13% below a direct broker connection.*

---

## The problem with naïve proxies

Most MQTT proxy implementations follow a straightforward pattern: read a packet, parse it,
inspect the payload, re-serialise it, write it to the backend. Every hop allocates. A broker
handling 100k msg/s allocates and frees a few hundred megabytes of heap per second just
shuffling bytes around. On arm64 Apple Silicon with LTO enabled, Rust's allocator is fast —
but the allocations are still there, and they show up on flamegraphs as a fat orange band at
the top of every hot function.

Aether was built to eliminate that band.

---

## Baseline numbers

All benchmarks run on Apple Silicon (M-series), release build with `lto = "fat"`,
`codegen-units = 1`, `panic = "abort"`.

| Configuration | Throughput | vs. direct |
|---------------|------------|------------|
| Direct broker (Mosquitto, no proxy) | ~109k msg/s | baseline |
| Aether proxy — no TLS | **~95k msg/s** | 87% |
| Aether proxy — TLS termination | **~91k msg/s** | 83% |

**Overhead: ~13% without TLS, ~17% with TLS.** That's the headline. Here's how we got there.

---

## Optimisation 1: `send_raw` instead of re-encoding

The first big win came from realising that the proxy receives raw MQTT bytes and then
re-encodes the *same packet* to send upstream. That's a double encode-decode with no
transformation.

The fix was a `send_raw` path: after parsing enough of the packet to decide whether to
forward it (topic filter, Wasm validation), we transmit the **original bytes** directly.

```rust
// Before: parse → transform → re-encode → write
let publish = Publish::read(&mut buf)?;
backend.send_unified_packet(Packet::Publish(publish)).await?;

// After: parse for inspection, send raw bytes as-is
let raw_bytes = buf.split_to(packet_len); // zero-copy slice
backend.write_all(&raw_bytes).await?;
```

This eliminated one `Publish::write()` call per message — ~15% of total CPU time on the
hot path.

---

## Optimisation 2: `topic_ref` and `payload_ref` — zero-alloc inspection

MQTT PUBLISH packets contain the topic string and payload inline. The mqttbytes crate
provides `topic_ref()` and `payload_ref()` methods that return `&str` and `&[u8]` slices
into the original buffer — no `String` or `Vec` allocation.

```rust
// Before: allocates String + Vec<u8>
let topic: String = publish.topic.clone();
let payload: Vec<u8> = publish.payload.to_vec();

// After: borrows into the existing BytesMut
let topic: &str = publish.topic_ref();       // &str into original buf
let payload: &[u8] = publish.payload_ref();  // &[u8] into original buf
```

Combined with `send_raw`, the hot path for a forwarded PUBLISH that passes Wasm validation
now does **zero heap allocations**.

---

## Optimisation 3: Bounded channels with explicit backpressure

The original design used `tokio::sync::mpsc::unbounded_channel()` for the internal
read/write queues. Unbounded channels hide backpressure and cause unbounded memory growth
under load — the classic "works great until 3am" problem.

We replaced them with bounded channels and explicit backpressure semantics:

```rust
// Read channel: 256 entries — blocks sender on full (backpressure)
let (read_tx, read_rx) = mpsc::channel::<BytesMut>(256);

// Sequencer input: 8192 entries with try_send (drops on full — sequencing is
// best-effort and must never block the forwarding hot path)
let (seq_tx, seq_rx) = mpsc::channel::<SequencerMessage>(8192);
seq_tx.try_send(msg).ok(); // non-blocking, intentional drop under load
```

Under load this gave us **more predictable latency** at the cost of occasional sequencer
drops — a trade-off that's correct for an observability feature.

---

## Optimisation 4: Lock-free stats with atomics

The original per-connection stats used `Arc<Mutex<Stats>>`. Every PUBLISH acquired a mutex
just to increment a counter. On a hot path that's thousands of times a second, that mutex
serialises all cores.

```rust
// Before: mutex for every counter
self.stats.lock().await.packets_sent += 1;

// After: atomic per counter, no lock
self.stats.packets_sent.fetch_add(1, Ordering::Relaxed);
```

Switching to `AtomicU64` with `Relaxed` ordering (we don't need sequentially-consistent
stats) removed the mutex from the critical path entirely.

---

## Optimisation 5: BLAKE3 for Merkle leaf hashing

The optional Merkle sequencer seals batches of messages into a Merkle tree for auditability.
Originally we used SHA-256 (`sha2` crate) for leaf hashing.

Switching to BLAKE3 on arm64 (which has hardware AES acceleration that BLAKE3 exploits) gave
**~3× throughput improvement** for the sequencer path, keeping sequencing overhead negligible
even at 95k msg/s.

```rust
// Before (sha2): ~200 MB/s on arm64
let hash = Sha256::digest(&combined).into();

// After (blake3): ~620 MB/s on arm64 with NEON
let mut h = blake3::Hasher::new();
h.update(topic.as_bytes());
h.update(payload);
*h.finalize().as_bytes()
```

---

## Architecture: why the channel design matters

```
Client TCP ──→ [read task] ──→ [channel 256] ──→ [write task] ──→ Backend TCP
                   │                                    ↑
                   │              [ArcSwap<Verifier>]   │
                   └──→ [Wasm verify] ─────────────────→┘
                   │
                   └──→ [seq channel 8192] ──→ [ChannelSequencer] ──→ Merkle tree
```

Each connection spawns two tasks: one reads from the client and validates, one writes to the
backend. The sequencer runs in a third task behind a separate channel. This isolates
sequencing jitter from forwarding latency — even if BLAKE3 hashing is slow for a batch,
the forward path keeps moving.

The `ArcSwap<SharedVerifier>` in the middle lets us hot-swap the Wasm validator on SIGHUP
without locking a single connection task.

---

## What the flamegraph showed

After profiling with `samply` on a 95k msg/s run, the top functions by CPU time were:

1. `tokio` reactor / `epoll_wait` — ~40% (correct: we're I/O bound)
2. `BytesMut::split_to` — ~8% (acceptable for zero-copy slice management)  
3. `blake3::Hasher::update` — ~4% (sequencer path, expected)
4. `wasmtime::Instance::call` — ~0% (Wasm verification disabled by default)

There were **no allocation-related functions** in the top 20. The `jemalloc` or system
allocator doesn't appear on the flamegraph at all — the zero-copy design paid off.

---

## Remaining overhead: where is the 13%?

The gap vs. direct broker comes from:

- **TCP read loop + packet framing**: Aether adds one extra TCP connection (client→proxy,
  proxy→broker) and must parse enough of the packet header to make a forwarding decision.
- **Channel overhead**: `mpsc::Sender::send().await` in the bounded channel path adds
  ~200ns per message under contention.
- **tokio task scheduling**: two tasks per connection vs. one in a single-threaded broker.

The TLS overhead (additional ~4%) is almost entirely in the TLS record layer — the
handshake is amortised over thousands of messages.

---

## Numbers in context

For perspective: the 13% overhead means that a deployment running at 100k msg/s through
Aether has about 12,850 "wasted" messages per second compared to a direct connection. At
that throughput, those 12,850 messages represent roughly **128 µs of latency budget** per
second of wall time — spread across all connections, effectively zero per message.

For IoT deployments where the bottleneck is network latency (RTT >> 1ms), the proxy overhead
is lost in the noise.

---

## What's next

Remaining hot path improvements identified for future work:

- **Connection draining on backpressure**: currently a slow client blocks the read task;
  a future `ConnectionHandler` version should park blocked tasks rather than holding the
  channel slot.
- **io_uring on Linux**: replacing tokio's `epoll` reactor with `io_uring` could push
  throughput another 10–15% by eliminating syscall overhead on the write path.
- **Batched TLS writes**: grouping multiple PUBLISH packets into one TLS record would reduce
  TLS overhead from 4% to near zero.

The proxy core is at 8/10. The remaining 2 points are infrastructure, not architecture.

---

*Aether is open source at [github.com/Dmytro-Kopylov-personal/aether](https://github.com/Dmytro-Kopylov-personal/aether). If you're
building IoT infrastructure that needs transparent MQTT inspection without sacrificing
throughput, give it a try.*
