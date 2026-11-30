#!/usr/bin/env bash
# ============================================================
#  UrbanMove — One-Command Local Stack Startup
#  Usage:  bash scripts/start.sh
# ============================================================

set -euo pipefail

GREEN='\033[0;32m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BOLD='\033[1m'
NC='\033[0m'

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo -e "${BOLD}${CYAN}"
echo "  ╔══════════════════════════════════════════════════╗"
echo "  ║       UrbanMove — Local Dev Environment         ║"
echo "  ║   Kafka + Flink + Kafka Connect + PG + Redis    ║"
echo "  ╚══════════════════════════════════════════════════╝"
echo -e "${NC}"

# ── Pre-flight checks ─────────────────────────────────────────────────────────
echo -e "${YELLOW}[0/8] Pre-flight checks...${NC}"
command -v docker >/dev/null || { echo "❌ docker not found. Install Docker Desktop."; exit 1; }
command -v docker compose >/dev/null 2>&1 || docker-compose version >/dev/null 2>&1 || \
    { echo "❌ docker compose not found."; exit 1; }

mkdir -p data/kafka-connect
mkdir -p config/grafana/provisioning/dashboards
mkdir -p flink-jobs

echo -e "  ${GREEN}✔ Docker found${NC}"
echo ""

# ── Step 1: Pull images individually with retry ───────────────────────────────
echo -e "${YELLOW}[1/8] Pulling Docker images one by one (retries on failure)...${NC}"

# Images from Docker Hub — pulled one at a time to avoid auth token expiry
DOCKERHUB_IMAGES=(
  "apache/kafka:3.7.1"
  "flink:1.18-scala_2.12-java11"
  "python:3.11-slim"
  "debian:12-slim"
  "postgres:15-alpine"
  "redis:7-alpine"
  "prom/prometheus:latest"
  "grafana/grafana:latest"
)

# Images from other registries (no Docker Hub auth needed)
OTHER_IMAGES=(
  "ghcr.io/kafbat/kafka-ui:latest"
)

pull_with_retry() {
  local IMAGE="$1"
  local MAX=3
  for attempt in $(seq 1 $MAX); do
    if docker pull "$IMAGE" --quiet 2>/dev/null; then
      echo -e "  ${GREEN}✔${NC} $IMAGE"
      return 0
    fi
    echo -e "  ${YELLOW}⚠${NC} $IMAGE — attempt $attempt/$MAX failed, retrying in 3s..."
    sleep 3
  done
  # Check if image already exists locally
  if docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo -e "  ${YELLOW}⚠${NC} $IMAGE — using locally cached version"
    return 0
  fi
  echo -e "  ${RED}✗${NC} $IMAGE — pull failed and no local cache found"
  return 1
}

PULL_FAILED=0
for IMG in "${DOCKERHUB_IMAGES[@]}"; do
  pull_with_retry "$IMG" || PULL_FAILED=1
done
for IMG in "${OTHER_IMAGES[@]}"; do
  pull_with_retry "$IMG" || PULL_FAILED=1
done

if [ "$PULL_FAILED" -eq 1 ]; then
  echo ""
  echo -e "  ${YELLOW}⚠ Some images could not be pulled. If local cache exists, startup will continue.${NC}"
fi
echo ""

# ── Step 2: Build custom images ───────────────────────────────────────────────
echo -e "${YELLOW}[2/8] Building custom images (Kafka Connect + Simulator)...${NC}"
DOCKER_BUILDKIT=1 docker compose build --pull=false
echo -e "  ${GREEN}✔ Images built${NC}"
echo ""

# ── Step 3: Start core infrastructure ─────────────────────────────────────────
echo -e "${YELLOW}[3/8] Starting core infrastructure (Kafka, PostgreSQL, Redis)...${NC}"
docker compose up -d kafka postgres redis
echo -e "  ${GREEN}✔ Core services started${NC}"
echo ""

# ── Step 4: Create Kafka topics ───────────────────────────────────────────────
echo -e "${YELLOW}[4/8] Creating Kafka topics...${NC}"
bash scripts/create-topics.sh
echo ""

# ── Step 5: Start remaining services ─────────────────────────────────────────
echo -e "${YELLOW}[5/8] Starting remaining services...${NC}"
docker compose up -d
echo -e "  ${GREEN}✔ All services started${NC}"
echo ""

# ── Step 6: Wait for Kafka Connect ───────────────────────────────────────────
echo -e "${YELLOW}[6/8] Waiting for Kafka Connect to finish loading plugins...${NC}"
TIMEOUT=180
ELAPSED=0
until curl -sf "http://localhost:8083/connectors" > /dev/null 2>&1; do
  sleep 5
  ELAPSED=$((ELAPSED + 5))
  echo "   Still waiting... (${ELAPSED}s / ${TIMEOUT}s)"
  if [ "$ELAPSED" -ge "$TIMEOUT" ]; then
    echo -e "${RED}❌ Kafka Connect did not start in time.${NC}"
    echo "   Run: docker compose logs kafka-connect"
    exit 1
  fi
done
echo -e "  ${GREEN}✔ Kafka Connect ready${NC}"
echo ""

# ── Step 7: Register connectors ───────────────────────────────────────────────
echo -e "${YELLOW}[7/8] Registering Kafka Connect connectors...${NC}"
bash scripts/register-connectors.sh
echo ""

# ── Step 8: Final status ──────────────────────────────────────────────────────
echo -e "${YELLOW}[8/8] Verifying all services...${NC}"
docker compose ps
echo ""

echo -e "${BOLD}${GREEN}"
echo "  ✅ UrbanMove Local Environment is READY!"
echo -e "${NC}"
echo -e "${BOLD}  Service URLs:${NC}"
echo "  ┌─────────────────────────────────────────────────────┐"
echo "  │  Kafka UI       →  http://localhost:8080            │"
echo "  │  Flink Web UI   →  http://localhost:8082            │"
echo "  │  Kafka Connect  →  http://localhost:8083            │"
echo "  │  Grafana        →  http://localhost:3000            │"
echo "  │  Prometheus     →  http://localhost:9090            │"
echo "  │  PostgreSQL     →  localhost:5432                   │"
echo "  │  Redis          →  localhost:6379                   │"
echo "  └─────────────────────────────────────────────────────┘"
echo ""
echo -e "${BOLD}  Credentials (.env file):${NC}"
echo "  Grafana  → admin / urbanmove_grafana"
echo "  Postgres → urbanmove / urbanmove_secret"
echo "  Redis    → urbanmove_redis"
echo ""
echo -e "${BOLD}  Useful commands:${NC}"
echo "  docker compose ps                    — service status"
echo "  docker compose logs -f simulator     — live event stream"
echo "  docker compose logs -f kafka-connect — connector logs"
echo "  docker compose down                  — stop everything"
echo "  docker compose down -v               — stop + wipe data"
echo ""
