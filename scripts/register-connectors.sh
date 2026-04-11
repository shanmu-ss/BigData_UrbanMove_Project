#!/usr/bin/env bash
# ============================================================
#  UrbanMove — Kafka Connect Connector Registration
#  Run after docker compose is up:  bash scripts/register-connectors.sh
# ============================================================

set -euo pipefail

CONNECT_URL="http://localhost:8083"
CONNECTORS_DIR="./config/kafka-connect/connectors"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${YELLOW}⏳ Waiting for Kafka Connect REST API...${NC}"
until curl -sf "$CONNECT_URL/connectors" > /dev/null; do
    echo "   Kafka Connect not ready — retrying in 5s..."
    sleep 5
done
echo -e "${GREEN}✅ Kafka Connect is ready!${NC}"
echo ""

# ── Helper: register a connector from a JSON file ─────────────────────────────
register_connector() {
    local FILE="$1"
    # Extract connector name using grep+sed (no python3 required)
    local NAME
    NAME=$(grep -o '"name"[[:space:]]*:[[:space:]]*"[^"]*"' "$FILE" | head -1 \
           | sed 's/.*"name"[[:space:]]*:[[:space:]]*"\([^"]*\)"/\1/')

    echo -n "  Registering $NAME... "

    HTTP_CODE=$(curl -s -o /tmp/connect_resp.json -w "%{http_code}" \
        -X POST "$CONNECT_URL/connectors" \
        -H "Content-Type: application/json" \
        -d @"$FILE")

    case "$HTTP_CODE" in
        201)
            echo -e "${GREEN}✔ Created${NC}"
            ;;
        409)
            echo -e "${YELLOW}⚠ Already exists (skipping)${NC}"
            ;;
        *)
            echo -e "${RED}✗ Failed (HTTP $HTTP_CODE)${NC}"
            cat /tmp/connect_resp.json
            echo ""
            ;;
    esac
}

echo "📡 Registering connectors from $CONNECTORS_DIR..."
echo ""

for FILE in "$CONNECTORS_DIR"/*.json; do
    register_connector "$FILE"
done

echo ""
echo "📋 Active connectors:"
CONNECTOR_LIST=$(curl -s "$CONNECT_URL/connectors")
# Parse connector names (simple bracket/quote strip — no python3)
echo "$CONNECTOR_LIST" | tr -d '[]"' | tr ',' '\n' | tr -d ' ' | grep -v '^$' | \
while read -r NAME; do
    STATE=$(curl -s "$CONNECT_URL/connectors/$NAME/status" \
            | grep -o '"state":"[^"]*"' | head -1 \
            | sed 's/"state":"\([^"]*\)"/\1/')
    if [ "$STATE" = "RUNNING" ]; then
        echo -e "  ${GREEN}✔${NC} $NAME: $STATE"
    else
        echo -e "  ${RED}✗${NC} $NAME: ${STATE:-UNKNOWN}"
    fi
done

echo ""
echo -e "${GREEN}✅ Connector registration complete!${NC}"
