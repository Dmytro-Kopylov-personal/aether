#!/bin/bash
# Aether demo traffic generator — publishes to diverse topics at ~20-50 msg/s
set -e

PORT="${1:-1883}"
HOST="${2:-localhost}"
DURATION="${3:-0}"  # 0 = run forever

echo "=== Aether Demo Publisher ==="
echo "Target: $HOST:$PORT"
echo "Topics: sensors/temp, sensors/humidity, sensors/pressure, alerts/critical, alerts/warning, events/login, events/logout, metrics/cpu, metrics/memory, commands/reboot"
echo "Press Ctrl+C to stop"
echo ""

TOPICS=(
  "sensors/temperature"
  "sensors/humidity"
  "sensors/pressure"
  "sensors/voltage"
  "alerts/critical"
  "alerts/warning"
  "alerts/info"
  "events/login"
  "events/logout"
  "events/pageview"
  "metrics/cpu"
  "metrics/memory"
  "metrics/disk"
  "commands/reboot"
  "commands/reload"
  "telemetry/gps"
  "telemetry/imu"
  "chat/messages"
  "orders/new"
  "orders/fulfilled"
)

PAYLOADS=(
  '{"value":42.5,"unit":"celsius"}'
  '{"value":68.2,"unit":"percent"}'
  '{"value":1013.25,"unit":"hPa"}'
  '{"value":12.1,"unit":"volts"}'
  '{"severity":"critical","message":"disk full"}'
  '{"severity":"warning","message":"cpu > 90%"}'
  '{"severity":"info","message":"backup complete"}'
  '{"user":"alice","ip":"10.0.0.1"}'
  '{"user":"bob","ip":"10.0.0.2"}'
  '{"page":"/dashboard","duration_ms":240}'
  '{"usage":92.3,"cores":8}'
  '{"used_gb":14.2,"total_gb":32}'
  '{"read_mbps":340,"write_mbps":120}'
  '{"target":"node-7","scheduled":true}'
  '{"config":"nginx","version":"1.25"}'
  '{"lat":48.8566,"lon":2.3522,"alt":35}'
  '{"accel_x":0.01,"accel_y":-0.03,"gyro_z":0.5}'
  'Hello from user alice!'
  '{"order_id":12345,"amount":99.99}'
  '{"order_id":12346,"status":"shipped"}'
)

COUNT=0
START=$(date +%s)

cleanup() {
  echo ""
  echo "Sent $COUNT messages in $(($(date +%s) - START))s"
  exit 0
}
trap cleanup INT TERM

while true; do
  # Pick a random topic
  ti=$((RANDOM % ${#TOPICS[@]}))
  topic="${TOPICS[$ti]}"

  # Pick a matching payload (same index) for variety, or random
  pi=$((RANDOM % ${#PAYLOADS[@]}))
  payload="${PAYLOADS[$pi]}"

  # QoS: mostly 0, sometimes 1
  qos=0
  if [ $((RANDOM % 10)) -eq 0 ]; then qos=1; fi

  mosquitto_pub -h "$HOST" -p "$PORT" -t "$topic" -m "$payload" -q "$qos" 2>/dev/null
  COUNT=$((COUNT + 1))

  # Occasionally send binary-ish payload (base64-looking)
  if [ $((RANDOM % 20)) -eq 0 ]; then
    mosquitto_pub -h "$HOST" -p "$PORT" -t "binary/data" -m "$(echo -n 'binary frame' | base64)" -q 0 2>/dev/null
    COUNT=$((COUNT + 1))
  fi

  # Vary rate: sleep a bit between messages (~15-30 msg/s)
  sleep 0.03

  # Stop after duration if set
  if [ "$DURATION" -gt 0 ] && [ $(($(date +%s) - START)) -ge "$DURATION" ]; then
    break
  fi
done

cleanup
