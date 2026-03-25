#!/usr/bin/env bash
# Register the Debezium MongoDB connector with Kafka Connect.
#
# Run this AFTER docker compose up -d and once kafka-connect is healthy.
# Check readiness first: curl -s http://localhost:8083/connectors
#
# Usage:
#   ./scripts/register_connector.sh
#   ./scripts/register_connector.sh --host localhost --port 8083

set -euo pipefail

HOST=${KAFKA_CONNECT_HOST:-localhost}
PORT=${KAFKA_CONNECT_PORT:-8083}
BASE_URL="http://${HOST}:${PORT}"
CONNECTOR_CONFIG="$(dirname "$0")/../config/debezium/mongodb-connector.json"

# ── Wait for Kafka Connect to be ready ────────────────────────────────────────
echo "Waiting for Kafka Connect at ${BASE_URL} ..."
for i in $(seq 1 30); do
  if curl -sf "${BASE_URL}/connectors" > /dev/null 2>&1; then
    echo "✓ Kafka Connect is ready"
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "✗ Kafka Connect not ready after 30 attempts. Is docker compose up running?"
    exit 1
  fi
  echo "  Attempt ${i}/30 — retrying in 5s ..."
  sleep 5
done

# ── Check if connector already exists ─────────────────────────────────────────
CONNECTOR_NAME="mongodb-fraud-connector"
EXISTING=$(curl -sf "${BASE_URL}/connectors/${CONNECTOR_NAME}" 2>/dev/null || echo "")

if [ -n "$EXISTING" ]; then
  echo "Connector '${CONNECTOR_NAME}' already exists. Deleting and re-registering ..."
  curl -sf -X DELETE "${BASE_URL}/connectors/${CONNECTOR_NAME}"
  sleep 2
fi

# ── Register connector ────────────────────────────────────────────────────────
echo "Registering connector from ${CONNECTOR_CONFIG} ..."
RESPONSE=$(curl -sf -X POST \
  -H "Content-Type: application/json" \
  --data "@${CONNECTOR_CONFIG}" \
  "${BASE_URL}/connectors")

echo "✓ Connector registered:"
echo "$RESPONSE" | python3 -m json.tool 2>/dev/null || echo "$RESPONSE"

# ── Verify connector status ────────────────────────────────────────────────────
echo ""
echo "Checking connector status (allow ~10s for startup) ..."
sleep 10

STATUS=$(curl -sf "${BASE_URL}/connectors/${CONNECTOR_NAME}/status")
echo "$STATUS" | python3 -m json.tool 2>/dev/null || echo "$STATUS"

CONNECTOR_STATE=$(echo "$STATUS" | python3 -c "import sys,json; print(json.load(sys.stdin)['connector']['state'])" 2>/dev/null || echo "UNKNOWN")

if [ "$CONNECTOR_STATE" = "RUNNING" ]; then
  echo ""
  echo "✓ Connector is RUNNING"
  echo ""
  echo "Transactions topic: fraud.fraud_detection.transactions"
  echo "Heartbeat topic:    debezium-heartbeat.fraud"
  echo ""
  echo "Consume transactions:"
  echo "  docker exec -it kafka kafka-console-consumer \\"
  echo "    --bootstrap-server kafka:9092 \\"
  echo "    --topic fraud.fraud_detection.transactions \\"
  echo "    --from-beginning"
else
  echo ""
  echo "✗ Connector state: ${CONNECTOR_STATE} (expected RUNNING)"
  echo "  Check logs: docker logs kafka-connect"
  exit 1
fi
