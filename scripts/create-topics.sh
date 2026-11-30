#!/usr/bin/env bash
# ============================================================
#  UrbanMove — Kafka Topic Setup Script
#  Run after docker compose is up:  bash scripts/create-topics.sh
# ============================================================

set -euo pipefail

KAFKA_CONTAINER="urbanmove-kafka"
BOOTSTRAP="localhost:9092"
KAFKA_BIN="/opt/kafka/bin"
REPLICATION=1          # 1 for local single-broker setup

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${YELLOW}⏳ Waiting for Kafka broker to be ready...${NC}"
until docker exec "$KAFKA_CONTAINER" \
    $KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list \
    > /dev/null 2>&1; do
    echo "   Kafka not ready yet — retrying in 5s..."
    sleep 5
done
echo -e "${GREEN}✅ Kafka is ready!${NC}"
echo ""

# ── Helper: create_topic <name> <partitions> <retention-ms> ──────────────────
create_topic() {
    local TOPIC="$1"
    local PARTS="$2"
    local RETENTION="$3"

    docker exec "$KAFKA_CONTAINER" $KAFKA_BIN/kafka-topics.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --partitions "$PARTS" \
        --replication-factor "$REPLICATION" \
        --config "retention.ms=$RETENTION" \
        --config "cleanup.policy=delete" \
        > /dev/null 2>&1

    echo -e "  ${GREEN}✔${NC} $TOPIC  (partitions=$PARTS, retention=$(( RETENTION / 86400000 ))d)"
}

echo "📋 Creating Kafka topics..."
echo ""

# ── Ingestion topics ──────────────────────────────────────────────────────────
echo "[ Ingestion ]"
create_topic "urbanmove.vehicle.telemetry"  6  604800000   # 7 days
create_topic "urbanmove.traffic.events"     3  604800000   # 7 days
create_topic "urbanmove.user.requests"      3   86400000   # 1 day

# ── Alert / output topics ─────────────────────────────────────────────────────
echo ""
echo "[ Alerts & Outputs ]"
create_topic "urbanmove.alerts.congestion"  3   86400000   # 1 day
create_topic "urbanmove.alerts.anomaly"     3   86400000   # 1 day
create_topic "urbanmove.eta.updates"        3    3600000   # 1 hour
create_topic "urbanmove.fleet.heatmap"      3    3600000   # 1 hour
create_topic "urbanmove.routing.results"    3    3600000   # 1 hour

# ── Dead-letter queues ────────────────────────────────────────────────────────
echo ""
echo "[ Dead-Letter Queues ]"
create_topic "urbanmove.dlq.vehicle-events"  1  604800000  # 7 days
create_topic "urbanmove.dlq.traffic-events"  1  604800000  # 7 days

echo ""
echo "📋 All topics:"
docker exec "$KAFKA_CONTAINER" $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --list | grep "^urbanmove" | sort

echo ""
echo -e "${GREEN}✅ Kafka topic setup complete!${NC}"
