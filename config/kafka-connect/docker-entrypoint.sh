#!/bin/bash
# ============================================================
#  Kafka Connect entrypoint
#  1. Generates connect-distributed.properties from env vars
#  2. Starts Kafka Connect
#  3. Waits for REST API ready + group coordination
#  4. Auto-registers JDBC Sink connectors (with retry)
# ============================================================
set -e

CONFIG=/opt/kafka/config/connect-distributed.properties

# Core settings from ECS env vars
BOOTSTRAP=${KAFKA_CONNECT_BOOTSTRAP_SERVERS:-${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}}
GROUP=${KAFKA_CONNECT_GROUP_ID:-urbanmove-connect}
KEY_CONV=${KAFKA_CONNECT_KEY_CONVERTER:-org.apache.kafka.connect.storage.StringConverter}
VAL_CONV=${KAFKA_CONNECT_VALUE_CONVERTER:-org.apache.kafka.connect.json.JsonConverter}
SCHEMAS=${KAFKA_CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE:-false}
PLUGIN=${KAFKA_CONNECT_PLUGIN_PATH:-/opt/kafka/plugins}
REST_PORT=${KAFKA_CONNECT_REST_PORT:-8083}

# DB settings (from ECS task env)
DB_HOST=${POSTGRES_HOST:-localhost}
DB_PORT=${POSTGRES_PORT:-5432}
DB_NAME=${POSTGRES_DB:-urbanmove_db}
DB_USER=${POSTGRES_USER:-urbanmove}
DB_PASS=${POSTGRES_PASSWORD:-}

# Use container IP for advertised host so distributed mode REST forwarding
# resolves correctly within the same container (must be set BEFORE config is written)
ADVERTISED_HOST=$(hostname -i 2>/dev/null | awk '{print $1}' || echo "localhost")
echo "[entrypoint] Container IP: ${ADVERTISED_HOST}"

cat > "$CONFIG" <<EOF
bootstrap.servers=${BOOTSTRAP}
group.id=${GROUP}
key.converter=${KEY_CONV}
value.converter=${VAL_CONV}
value.converter.schemas.enable=${SCHEMAS}
plugin.path=${PLUGIN}
rest.host.name=0.0.0.0
rest.port=${REST_PORT}
rest.advertised.host.name=${ADVERTISED_HOST}
rest.advertised.port=${REST_PORT}
config.storage.topic=_connect-configs
offset.storage.topic=_connect-offsets
status.storage.topic=_connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.flush.interval.ms=10000
EOF

echo "[entrypoint] Starting Kafka Connect against ${BOOTSTRAP} (advertised=${ADVERTISED_HOST}:${REST_PORT})"
/opt/kafka/bin/connect-distributed.sh "$CONFIG" &
KC_PID=$!

# ── Wait for REST API to be ready ─────────────────────────────
echo "[entrypoint] Waiting for Kafka Connect REST API..."
MAX_WAIT=120
WAITED=0
until curl -sf "http://localhost:${REST_PORT}/" >/dev/null 2>&1; do
    sleep 3
    WAITED=$((WAITED+3))
    if [ $WAITED -ge $MAX_WAIT ]; then
        echo "[entrypoint] Timed out waiting for REST API"
        break
    fi
done

# ── Wait for distributed group coordination to complete ────────
# The worker must join the Kafka consumer group and become leader
# before it can accept connector POST requests without forwarding
# to a stale cached leader URL.
echo "[entrypoint] Waiting 90s for group coordinator election..."
sleep 90

echo "[entrypoint] Registering connectors..."
JDBC_URL="jdbc:postgresql://${DB_HOST}:${DB_PORT}/${DB_NAME}"

# ---- Helper: register with retry on failure ----
register_connector() {
    local NAME="$1"
    local BODY="$2"
    local MAX_RETRIES=5
    local RETRY=0

    while [ $RETRY -lt $MAX_RETRIES ]; do
        local STATUS
        STATUS=$(curl -sf "http://localhost:${REST_PORT}/connectors/${NAME}" -o /dev/null -w "%{http_code}" 2>/dev/null || echo "0")
        if [ "$STATUS" = "200" ]; then
            echo "[entrypoint] Connector '${NAME}' already registered"
            return 0
        fi

        echo "[entrypoint] Registering '${NAME}' (attempt $((RETRY+1))/$MAX_RETRIES)..."
        local HTTP_CODE
        HTTP_CODE=$(curl -sf -X POST "http://localhost:${REST_PORT}/connectors" \
             -H "Content-Type: application/json" \
             -d "${BODY}" \
             -o /dev/null -w "%{http_code}" 2>/dev/null || echo "0")

        if [ "$HTTP_CODE" = "201" ] || [ "$HTTP_CODE" = "200" ]; then
            echo "[entrypoint] Connector '${NAME}' registered OK (HTTP ${HTTP_CODE})"
            return 0
        fi

        RETRY=$((RETRY+1))
        if [ $RETRY -lt $MAX_RETRIES ]; then
            echo "[entrypoint] Registration failed (HTTP ${HTTP_CODE}), retrying in 30s..."
            sleep 30
        fi
    done
    echo "[entrypoint] WARN: '${NAME}' registration failed after ${MAX_RETRIES} attempts"
}

# ---- Vehicle Events Sink ----
register_connector "jdbc-sink-vehicle-events" "{
  \"name\": \"jdbc-sink-vehicle-events\",
  \"config\": {
    \"connector.class\": \"io.confluent.connect.jdbc.JdbcSinkConnector\",
    \"tasks.max\": \"2\",
    \"topics\": \"urbanmove.vehicle.telemetry\",
    \"connection.url\": \"${JDBC_URL}\",
    \"connection.user\": \"${DB_USER}\",
    \"connection.password\": \"${DB_PASS}\",
    \"auto.create\": \"false\",
    \"auto.evolve\": \"false\",
    \"insert.mode\": \"insert\",
    \"table.name.format\": \"vehicle_events\",
    \"pk.mode\": \"none\",
    \"fields.whitelist\": \"vehicle_id,timestamp,latitude,longitude,speed_kmh,heading_degrees,road_segment_id,status,passenger_count,battery_level,engine_temp_c\",
    \"key.converter\": \"org.apache.kafka.connect.storage.StringConverter\",
    \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
    \"value.converter.schemas.enable\": \"true\",
    \"errors.tolerance\": \"all\",
    \"errors.log.enable\": \"true\",
    \"errors.deadletterqueue.topic.name\": \"urbanmove.dlq.vehicle-events\",
    \"errors.deadletterqueue.topic.replication.factor\": \"1\"
  }
}"

# ---- Alerts Sink ----
register_connector "jdbc-sink-alerts" "{
  \"name\": \"jdbc-sink-alerts\",
  \"config\": {
    \"connector.class\": \"io.confluent.connect.jdbc.JdbcSinkConnector\",
    \"tasks.max\": \"1\",
    \"topics\": \"urbanmove.alerts\",
    \"connection.url\": \"${JDBC_URL}\",
    \"connection.user\": \"${DB_USER}\",
    \"connection.password\": \"${DB_PASS}\",
    \"auto.create\": \"false\",
    \"auto.evolve\": \"false\",
    \"insert.mode\": \"insert\",
    \"table.name.format\": \"alerts\",
    \"pk.mode\": \"none\",
    \"fields.whitelist\": \"alert_type,severity,segment_id,vehicle_id,message\",
    \"key.converter\": \"org.apache.kafka.connect.storage.StringConverter\",
    \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
    \"value.converter.schemas.enable\": \"true\",
    \"errors.tolerance\": \"all\",
    \"errors.log.enable\": \"true\"
  }
}"

# ---- Congestion Sink ----
# Reads from urbanmove.traffic.events (simulator raw congestion events).
# Field names match the congestion_snapshots table exactly:
#   segment_id, timestamp, congestion_score, average_speed_kmh, vehicle_count, incident_detected
# NOTE: urbanmove.congestion is Flink's aggregated analytics stream — it has
# different fields (window_start/end, avg_speed_kmh) and is NOT sunk here.
register_connector "jdbc-sink-congestion" "{
  \"name\": \"jdbc-sink-congestion\",
  \"config\": {
    \"connector.class\": \"io.confluent.connect.jdbc.JdbcSinkConnector\",
    \"tasks.max\": \"1\",
    \"topics\": \"urbanmove.traffic.events\",
    \"connection.url\": \"${JDBC_URL}\",
    \"connection.user\": \"${DB_USER}\",
    \"connection.password\": \"${DB_PASS}\",
    \"auto.create\": \"false\",
    \"auto.evolve\": \"false\",
    \"insert.mode\": \"insert\",
    \"table.name.format\": \"congestion_snapshots\",
    \"pk.mode\": \"none\",
    \"fields.whitelist\": \"segment_id,timestamp,congestion_score,average_speed_kmh,vehicle_count,incident_detected\",
    \"key.converter\": \"org.apache.kafka.connect.storage.StringConverter\",
    \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
    \"value.converter.schemas.enable\": \"true\",
    \"errors.tolerance\": \"all\",
    \"errors.log.enable\": \"true\",
    \"errors.deadletterqueue.topic.name\": \"urbanmove.dlq.traffic-events\",
    \"errors.deadletterqueue.topic.replication.factor\": \"1\"
  }
}"

echo "[entrypoint] Connector registration complete"
echo "[entrypoint] Registered connectors:"
curl -sf "http://localhost:${REST_PORT}/connectors" 2>/dev/null || true

echo "[entrypoint] Kafka Connect running (PID=${KC_PID})..."
wait ${KC_PID}
