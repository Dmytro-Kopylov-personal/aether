#!/bin/bash
# View captured packets from events file

EVENTS_FILE="${1:-packets.jsonl}"

if [ ! -f "$EVENTS_FILE" ]; then
    echo "Error: Events file '$EVENTS_FILE' not found"
    echo "Usage: $0 [events_file.jsonl]"
    exit 1
fi

echo "Viewing packets from: $EVENTS_FILE"
echo ""
echo "=== All Packets ==="
cat "$EVENTS_FILE" | jq '.'

echo ""
echo "=== Summary ==="
cat "$EVENTS_FILE" | jq -s '
  group_by(.kind.mqtt.packet_type) |
  map({packet_type: .[0].kind.mqtt.packet_type, count: length}) |
  sort_by(.count) | reverse
'

echo ""
echo "=== PUBLISH Packets ==="
cat "$EVENTS_FILE" | jq 'select(.kind.mqtt.packet_type == "PUBLISH") | {
  timestamp,
  direction,
  topic: .kind.mqtt.topic,
  payload_len: .kind.mqtt.payload_len,
  qos: .kind.mqtt.qos
}'
