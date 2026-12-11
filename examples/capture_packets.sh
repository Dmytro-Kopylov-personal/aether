#!/bin/bash
# Example script to capture and view MQTT packets

# Start proxy with packet capture
echo "Starting proxy with packet capture..."
cargo run -- \
  --proxy-port 1883 \
  --backend-host localhost \
  --backend-port 1884 \
  --enable-events \
  --events-file packets.jsonl &

PROXY_PID=$!
echo "Proxy started (PID: $PROXY_PID)"
echo "Capturing packets to packets.jsonl"
echo ""
echo "To view packets in real-time, run in another terminal:"
echo "  tail -f packets.jsonl | jq '.'"
echo ""
echo "To view only PUBLISH packets:"
echo "  tail -f packets.jsonl | jq 'select(.kind.mqtt.packet_type == \"PUBLISH\")'"
echo ""
echo "Press Ctrl+C to stop the proxy"

# Wait for proxy to exit
wait $PROXY_PID
