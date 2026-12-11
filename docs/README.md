# Aether Documentation

## User Reference

- **[CLI Flags Reference](user/CLI_FLAGS.md)** — All command-line flags and YAML configuration options
- **[HTTP API Reference](user/HTTP_API.md)** — REST API for events, search, topics, connections, stats, and sessions
- **[Recording Sessions](user/SESSIONS.md)** — Named recordings, lifecycle workflow, and JSONL/CSV/PCAP export

## Guides

- **[TLS Configuration & Testing](guides/TLS_TESTING.md)** — TLS termination, upstream TLS, end-to-end TLS, mTLS, and certificate generation
- **[Docker & Kubernetes Deployment](guides/DOCKER_DEPLOYMENT.md)** — Docker Compose stack, container build, Helm chart, and Prometheus scraping
- **[WebSocket Capture Client](guides/WEBSOCKET_CAPTURE_CLIENT.md)** — Consuming the live WebSocket event stream
- **[Performance Benchmarking](guides/BENCHMARKING.md)** — Running throughput, latency, and WebSocket overhead benchmarks

## Architecture & Security

- **[Architecture](developer/ARCHITECTURE.md)** — Hot path, concurrency model, framing, capture pipeline, and module layout
- **[Security Architecture & Controls](SECURITY_REVIEW.md)** — TLS, authentication, input sanitization, fuzzing, and operational guidance
- **[Main README](../README.md)** — Quick start, feature overview, and comparison
