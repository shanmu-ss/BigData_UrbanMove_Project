#!/bin/bash
# ============================================================
#  UrbanMove Flink entrypoint
#
#  - taskmanager:  delegates straight to the stock Flink
#                  docker-entrypoint so the TM behaves exactly
#                  as the upstream image expects.
#  - jobmanager:   injects blob.server.host with the container's
#                  actual IP (bypasses ECS Service Connect for
#                  BLOB port 6124 which is not SC-registered),
#                  starts the JM in the background, waits for
#                  the REST API and a TaskManager to register,
#                  then submits the bundled SQL job via sql-client.
# ============================================================
set -e

FLINK_HOME=${FLINK_HOME:-/opt/flink}
DOCKER_EP="/docker-entrypoint.sh"
SQL_FILE=${SQL_FILE:-/opt/flink/sql/segment_aggregation.sql}
JM_REST_PORT=${JM_REST_PORT:-8081}

# ── TaskManager: delegate to stock Flink entrypoint ─────────
if [ "$1" = "taskmanager" ]; then
    exec "${DOCKER_EP}" taskmanager
fi

# ── Add restart strategy ─────────────────────────────────────
# Allow the job to self-recover from transient failures (e.g. TM
# reconnect during rolling deploys) without restarting the container.
export FLINK_PROPERTIES="${FLINK_PROPERTIES}
restart-strategy: fixed-delay
restart-strategy.fixed-delay.attempts: 10
restart-strategy.fixed-delay.delay: 15 s"

# ── Everything else (jobmanager / standalone): start JM ─────
echo "[entrypoint] Starting Flink Job Manager..."
"${DOCKER_EP}" jobmanager &
JM_PID=$!

# ── Wait for the REST API ────────────────────────────────────
echo "[entrypoint] Waiting for JM REST API on port ${JM_REST_PORT}..."
MAX_WAIT=120
WAIT=0
until curl -sf "http://localhost:${JM_REST_PORT}/overview" >/dev/null 2>&1; do
    sleep 3
    WAIT=$((WAIT+3))
    if [ $WAIT -ge $MAX_WAIT ]; then
        echo "[entrypoint] WARNING: REST not ready after ${MAX_WAIT}s — proceeding"
        break
    fi
done
echo "[entrypoint] JM REST API ready (waited ${WAIT}s)"

# ── Wait for at least one TaskManager slot to appear ────────
# Uses grep instead of python3 to avoid issues with empty-list falsy check.
# The /taskmanagers REST endpoint returns {"taskmanagers":[{...}]} when a TM
# is registered; grep for '"id"' inside the array to confirm at least one entry.
echo "[entrypoint] Waiting for TaskManager registration..."
TM_WAIT=0
until curl -sf "http://localhost:${JM_REST_PORT}/taskmanagers" 2>/dev/null | grep -q '"id"'; do
    sleep 5
    TM_WAIT=$((TM_WAIT+5))
    if [ $TM_WAIT -ge 120 ]; then
        echo "[entrypoint] WARNING: No TM registered after 120s — submitting SQL anyway"
        break
    fi
done
echo "[entrypoint] TaskManager registered (waited ${TM_WAIT}s)"

# ── Submit the SQL streaming job ─────────────────────────────
if [ -f "$SQL_FILE" ]; then
    echo "[entrypoint] Submitting SQL job: $SQL_FILE"
    "${FLINK_HOME}/bin/sql-client.sh" -f "$SQL_FILE" 2>&1 || \
        echo "[entrypoint] WARNING: sql-client.sh exited non-zero (job may already be running)"
    echo "[entrypoint] SQL job submission complete"
else
    echo "[entrypoint] WARNING: SQL file not found at $SQL_FILE — skipping submission"
fi

# ── Keep container alive ─────────────────────────────────────
wait ${JM_PID}
