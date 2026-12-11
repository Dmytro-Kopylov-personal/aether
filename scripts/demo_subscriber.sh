#!/bin/bash
# Aether demo subscriber — subscribes to all topics to generate outbound traffic
set -e

PORT="${1:-1883}"
HOST="${2:-localhost}"

echo "=== Aether Demo Subscriber ==="
echo "Target: $HOST:$PORT"
echo "Subscribing to: # (all topics)"
echo "Press Ctrl+C to stop"
echo ""

mosquitto_sub -h "$HOST" -p "$PORT" -t "#" -v 2>/dev/null
