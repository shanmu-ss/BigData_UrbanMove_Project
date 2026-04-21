#!/bin/bash
# ============================================================
#  Kafka KRaft startup script for ECS Fargate
#  Generates server.properties from environment variables,
#  formats the storage, starts the broker, then creates topics.
# ============================================================
set -e

KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
CONFIG_DIR=${KAFKA_HOME}/config/kraft
CONFIG_FILE=${CONFIG_DIR}/server.properties
LOG_DIR=${KAFKA_HOME}/logs

# ── Required env vars (set by ECS task definition) ───────────
NODE_ID=${KAFKA_NODE_ID:-1}
PROCESS_ROLES=${KAFKA_PROCESS_ROLES:-broker,controller}
CONTROLLER_VOTERS=${KAFKA_CONTROLLER_QUORUM_VOTERS:-1@localhost:9093}
LISTENERS=${KAFKA_LISTENERS:-PLAINTEXT://:9092,CONTROLLER://:9093}
PROTO_MAP=${KAFKA_LISTENER_SECURITY_PROTOCOL_MAP:-PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT}
CONTROLLER_LISTENER=${KAFKA_CONTROLLER_LISTENER_NAMES:-CONTROLLER}
AUTO_CREATE=${KAFKA_AUTO_CREATE_TOPICS:-false}
REPLICATION=${KAFKA_DEFAULT_REPLICATION_FACTOR:-1}
MIN_ISR=${KAFKA_MIN_INSYNC_REPLICAS:-1}
NUM_PARTITIONS=${KAFKA_NUM_PARTITIONS:-3}
LOG_RETENTION=${KAFKA_LOG_RETENTION_HOURS:-72}
OFFSETS_REPLICATION=${KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR:-1}
CREATE_TOPICS=${KAFKA_CREATE_TOPICS:-}

# Use the container's actual IP for advertised.listeners so that
# the Kafka AdminClient (kafka-topics.sh) can reconnect after
# bootstrap without depending on the Service Connect DNS "kafka"
# which may not be resolvable from within the same container during startup.
CONTAINER_IP=$(hostname -i 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")
# Advertise the ECS Service Connect DNS alias so all intra-cluster clients
# (kafka-python, Kafka Connect, Flink) can reconnect after bootstrap without
# hitting the stale Cloud Map name kafka.urbanmove-prod.local
ADVERTISED="PLAINTEXT://kafka:9092"
echo "[kafka-start] Container IP: ${CONTAINER_IP}, advertised.listeners: ${ADVERTISED}"

echo "[kafka-start] Generating KRaft server.properties..."
mkdir -p ${CONFIG_DIR} ${LOG_DIR}

cat > ${CONFIG_FILE} <<EOF
node.id=${NODE_ID}
process.roles=${PROCESS_ROLES}
controller.quorum.voters=${CONTROLLER_VOTERS}
listeners=${LISTENERS}
advertised.listeners=${ADVERTISED}
listener.security.protocol.map=${PROTO_MAP}
controller.listener.names=${CONTROLLER_LISTENER}
inter.broker.listener.name=PLAINTEXT
log.dirs=${LOG_DIR}
auto.create.topics.enable=${AUTO_CREATE}
default.replication.factor=${REPLICATION}
min.insync.replicas=${MIN_ISR}
num.partitions=${NUM_PARTITIONS}
log.retention.hours=${LOG_RETENTION}
offsets.topic.replication.factor=${OFFSETS_REPLICATION}
group.initial.rebalance.delay.ms=0
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
EOF

# ── Format storage (idempotent — skips if already formatted) ──
CLUSTER_ID=$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)
${KAFKA_HOME}/bin/kafka-storage.sh format -t ${CLUSTER_ID} -c ${CONFIG_FILE} --ignore-formatted 2>&1 || true

echo "[kafka-start] Starting Kafka broker (KRaft)..."
${KAFKA_HOME}/bin/kafka-server-start.sh ${CONFIG_FILE} &
KAFKA_PID=$!

# ── Wait for broker to be ready ───────────────────────────────
echo "[kafka-start] Waiting for broker to be ready..."
MAX_WAIT=120
WAIT=0
until ${KAFKA_HOME}/bin/kafka-topics.sh --bootstrap-server ${CONTAINER_IP}:9092 --list >/dev/null 2>&1; do
    sleep 2
    WAIT=$((WAIT+2))
    if [ $WAIT -ge $MAX_WAIT ]; then
        echo "[kafka-start] Timed out waiting for broker"
        break
    fi
done
echo "[kafka-start] Broker is ready"

# ── Extra stabilisation wait ──────────────────────────────────
# The --list readiness check passes as soon as the listener socket is open,
# but the KRaft controller may still be finishing its epoch transition.
# A brief sleep avoids a race where the first CreateTopic request is silently
# dropped, leaving some topics uncreated.
sleep 5

# ── Create topics (with per-topic retry) ─────────────────────
# Now that broker advertises its own IP, kafka-topics.sh connects to
# CONTAINER_IP:9092 → broker returns metadata with advertised CONTAINER_IP:9092
# → AdminClient reconnects to CONTAINER_IP:9092 (same host) → succeeds
# Connect internal topics require cleanup.policy=compact
COMPACT_TOPICS="_connect-configs _connect-offsets _connect-status"

create_topic() {
    local TNAME="$1" TPARTS="$2" TREP="$3" EXTRA_CONFIG="$4"
    local MAX_RETRIES=8 ATTEMPT=0
    while true; do
        # Issue the create command (--if-not-exists avoids error if it already exists)
        ${KAFKA_HOME}/bin/kafka-topics.sh \
            --bootstrap-server ${CONTAINER_IP}:9092 \
            --create --if-not-exists \
            --topic "${TNAME}" \
            --partitions "${TPARTS}" \
            --replication-factor "${TREP}" \
            ${EXTRA_CONFIG} 2>&1 || true

        # Verify the topic actually exists (exit code 0 on success)
        if ${KAFKA_HOME}/bin/kafka-topics.sh \
                --bootstrap-server ${CONTAINER_IP}:9092 \
                --describe --topic "${TNAME}" >/dev/null 2>&1; then
            echo "[kafka-start] Topic ${TNAME} verified OK"
            return 0
        fi

        ATTEMPT=$((ATTEMPT+1))
        if [ $ATTEMPT -ge $MAX_RETRIES ]; then
            echo "[kafka-start] ERROR: Topic ${TNAME} not found after ${MAX_RETRIES} attempts — giving up"
            return 1
        fi
        echo "[kafka-start] Topic ${TNAME} not yet visible, retrying in 3s (attempt ${ATTEMPT}/${MAX_RETRIES})..."
        sleep 3
    done
}

if [ -n "${CREATE_TOPICS}" ]; then
    echo "[kafka-start] Creating topics: ${CREATE_TOPICS}"
    IFS=',' read -ra TOPICS <<< "${CREATE_TOPICS}"
    for TOPIC_DEF in "${TOPICS[@]}"; do
        IFS=':' read -ra PARTS <<< "${TOPIC_DEF}"
        TNAME="${PARTS[0]}"
        TPARTS="${PARTS[1]:-3}"
        TREP="${PARTS[2]:-1}"
        # Determine if this topic needs compact cleanup policy
        EXTRA_CONFIG=""
        for ct in $COMPACT_TOPICS; do
            if [ "$TNAME" = "$ct" ]; then
                EXTRA_CONFIG="--config cleanup.policy=compact"
                break
            fi
        done
        echo "[kafka-start]  Creating: ${TNAME} (partitions=${TPARTS}, replication=${TREP}) ${EXTRA_CONFIG}"
        create_topic "${TNAME}" "${TPARTS}" "${TREP}" "${EXTRA_CONFIG}" || true
    done
    echo "[kafka-start] Topics created:"
    ${KAFKA_HOME}/bin/kafka-topics.sh --bootstrap-server ${CONTAINER_IP}:9092 --list
fi

echo "[kafka-start] Broker ready. Waiting..."
wait ${KAFKA_PID}
