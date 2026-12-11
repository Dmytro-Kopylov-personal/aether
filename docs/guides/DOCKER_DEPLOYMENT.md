# Docker & Kubernetes Deployment Guide

## Quick Start with Docker Compose

The compose stack runs Aether in front of a Mosquitto broker locally.

```bash
cd docker
docker compose up --build
```

| Port | Purpose |
|------|---------|
| 1883 | MQTT — connect your clients here |
| 1884 | Mosquitto backend (internal) |
| 8080 | HTTP API + UI |
| 9090 | Prometheus metrics |

MQTT clients should point at `localhost:1883`. Aether proxies traffic to Mosquitto on port 1884.

## Building the Image Manually

```bash
# From the repository root
docker build -f docker/Dockerfile -t aether:latest .

# Run standalone (supply your own backend)
docker run --rm \
  -p 1883:1883 \
  -p 9090:9090 \
  -e RUST_LOG=info \
  aether:latest \
    --proxy-port 1883 \
    --backend-host <broker-host> \
    --backend-port 1883 \
    --metrics-port 9090
```

## Key CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--proxy-port` | `1883` | Port Aether listens on for MQTT clients |
| `--backend-host` | `localhost` | Hostname of the upstream MQTT broker |
| `--backend-port` | `1884` | Port of the upstream MQTT broker |
| `--metrics-port` | — | Prometheus `/metrics` HTTP endpoint |
| `--log-format` | `text` | Log format: `text` or `json` |
| `--max-connections` | `10000` | Maximum concurrent client connections |
| `--sqlite-enabled` | — | Enable SQLite event storage |
| `--sqlite-path` | `aether.db` | SQLite database path |
| `--http-port` | — | HTTP API + UI port (requires `--sqlite-enabled`) |
| `--events-websocket-enabled` | — | Enable real-time WebSocket event stream |

## Environment Variables

| Variable | Description |
|----------|-------------|
| `RUST_LOG` | Log level filter, e.g. `info`, `debug`, `aether=trace` |

## Kubernetes / Helm Deployment

### Prerequisites

- A Kubernetes cluster (1.22+)
- `helm` 3.x installed
- An MQTT broker reachable from the cluster (e.g. a `mosquitto` Deployment)
- The `aether` image pushed to a registry accessible by your cluster

### Install

```bash
# Push your image first
docker tag aether:latest <registry>/aether:0.2.0
docker push <registry>/aether:0.2.0

# Install the Helm chart
helm install aether ./helm \
  --set image.repository=<registry>/aether \
  --set image.tag=0.2.0 \
  --set config.backendHost=mosquitto \
  --set config.backendPort=1883
```

### Upgrade

```bash
helm upgrade aether ./helm --reuse-values --set image.tag=<new-tag>
```

### Uninstall

```bash
helm uninstall aether
```

### Common `values.yaml` Overrides

```yaml
replicaCount: 3          # Scale horizontally

image:
  repository: myregistry.io/aether
  tag: "0.2.0"

config:
  backendHost: "mosquitto.mqtt.svc.cluster.local"
  backendPort: 1883
  maxConnections: 50000
  logFormat: "json"
  rustLog: "warn"

resources:
  requests:
    cpu: "200m"
    memory: "128Mi"
  limits:
    cpu: "2000m"
    memory: "512Mi"
```

## Prometheus Metrics Scraping

Aether exposes a `/metrics` endpoint on `--metrics-port` (no default; the compose stack sets `9090`).

### Static scrape config (`prometheus.yml`)

```yaml
scrape_configs:
  - job_name: aether
    static_configs:
      - targets: ["<aether-host>:9090"]
```

### Prometheus Operator — ServiceMonitor

Enable the bundled `ServiceMonitor` in `values.yaml`:

```yaml
serviceMonitor:
  enabled: true
```

This requires the [Prometheus Operator](https://github.com/prometheus-operator/prometheus-operator) CRDs to be installed. Add `helm/templates/servicemonitor.yaml` when enabling, pointing at the `metrics` port.

### Key metrics to watch

| Metric | Description |
|--------|-------------|
| `aether_connections_active` | Current open client connections |
| `aether_messages_total` | Total messages proxied (by direction) |
| `aether_message_latency_seconds` | End-to-end proxy latency histogram |
| `aether_errors_total` | Proxy errors by type |
