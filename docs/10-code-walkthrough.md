# Code Walkthrough

> [← Troubleshooting](09-troubleshooting.md) | [README →](../README.md)

---

## Table of Contents

- [Vehicle Simulator — `simulator/vehicle_simulator.py`](#vehicle-simulator)
- [Alerts Processor — `alerts-processor/processor.py`](#alerts-processor)
- [FastAPI Service — `api/main.py`](#fastapi-service)
- [Database Schema — `api/init_db.sql`](#database-schema)
- [Kafka Startup Script — `kafka-broker/kafka-start.sh`](#kafka-startup-script)
- [Terraform: Networking — `vpc.tf`](#terraform-networking)
- [Terraform: Self-Hosted Kafka — `msk.tf`](#terraform-self-hosted-kafka)
- [Terraform: ECS Services — `ecs.tf`](#terraform-ecs-services)
- [Terraform: Variables — `variables.tf`](#terraform-variables)
- [Terraform: Outputs — `outputs.tf`](#terraform-outputs)
- [Docker Compose — Local Stack](#docker-compose--local-stack)

---

## Vehicle Simulator

**File:** `simulator/vehicle_simulator.py`

### Overall Structure

```python
# ── 1. Imports and config ─────────────────────────────────────────────
import os, json, time, random, math
from confluent_kafka import Producer

KAFKA_BROKER    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC           = os.getenv("KAFKA_TOPIC", "urbanmove.vehicle.telemetry")
TRAFFIC_TOPIC   = os.getenv("KAFKA_TRAFFIC_TOPIC", "urbanmove.traffic.events")
NUM_VEHICLES    = int(os.getenv("NUM_VEHICLES", "50"))
EVENTS_PER_SEC  = int(os.getenv("EVENTS_PER_SECOND", "10"))
CENTER_LAT      = float(os.getenv("CENTER_LAT", "40.7128"))   # NYC
CENTER_LON      = float(os.getenv("CENTER_LON", "-74.0060"))

# ── 2. Vehicle state ──────────────────────────────────────────────────
class Vehicle:
    def __init__(self, vehicle_id: str):
        self.vehicle_id     = vehicle_id
        self.latitude       = CENTER_LAT + random.uniform(-0.1, 0.1)
        self.longitude      = CENTER_LON + random.uniform(-0.1, 0.1)
        self.speed_kmh      = random.uniform(20, 80)
        self.battery_level  = random.uniform(30, 100)
        self.engine_temp_c  = random.uniform(60, 90)
        self.road_segment   = f"SEG-{random.randint(0, 99):04d}"
        self.status         = "active"

    def tick(self):
        """Advance state by one simulation step."""
        # GPS drift — small random walk
        self.latitude  += random.uniform(-0.001, 0.001)
        self.longitude += random.uniform(-0.001, 0.001)

        # Speed: random walk, clamped to 0-120
        self.speed_kmh = max(0, min(120,
            self.speed_kmh + random.uniform(-10, 10)))

        # Battery drains slowly; if low, vehicle enters maintenance
        self.battery_level = max(0, self.battery_level - random.uniform(0, 0.1))
        if self.battery_level < 10:
            self.status = "maintenance"

        # Engine temperature rises with speed, cools at idle
        target_temp = 60 + (self.speed_kmh / 120) * 60   # 60–120°C range
        self.engine_temp_c += (target_temp - self.engine_temp_c) * 0.1

        # Occasional road segment change
        if random.random() < 0.05:
            self.road_segment = f"SEG-{random.randint(0, 99):04d}"

# ── 3. Schema envelope ────────────────────────────────────────────────
TELEMETRY_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "vehicle_telemetry",
    "fields": [
        {"field": "vehicle_id",      "type": "string"},
        {"field": "latitude",        "type": "float64"},
        # ... all other fields
    ]
}

def make_envelope(vehicle: Vehicle) -> dict:
    """Wrap payload in Kafka Connect schema envelope."""
    return {
        "schema": TELEMETRY_SCHEMA,
        "payload": {
            "vehicle_id":      vehicle.vehicle_id,
            "latitude":        vehicle.latitude,
            "longitude":       vehicle.longitude,
            "speed_kmh":       round(vehicle.speed_kmh, 2),
            "battery_level":   round(vehicle.battery_level, 2),
            "engine_temp_c":   round(vehicle.engine_temp_c, 2),
            "road_segment_id": vehicle.road_segment,
            "status":          vehicle.status,
            "timestamp":       datetime.utcnow().isoformat() + "Z"
        }
    }

# ── 4. Main loop ──────────────────────────────────────────────────────
def main():
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    vehicles = [Vehicle(f"VH-{i:04d}") for i in range(NUM_VEHICLES)]
    interval = 1.0 / EVENTS_PER_SEC   # time between bursts

    while True:
        start = time.time()
        for vehicle in vehicles:
            vehicle.tick()
            envelope = make_envelope(vehicle)
            producer.produce(
                TOPIC,
                value=json.dumps(envelope).encode("utf-8"),
                on_delivery=delivery_callback
            )
            producer.produce(     # also publish to traffic events topic
                TRAFFIC_TOPIC,
                value=json.dumps(envelope).encode("utf-8")
            )
        producer.poll(0)          # trigger delivery callbacks without blocking
        elapsed = time.time() - start
        time.sleep(max(0, interval - elapsed))
```

### Key Design Decisions

- **`producer.poll(0)`** — non-blocking poll that processes delivery callbacks and flushes the internal queue. Without this, the producer buffer fills up and `produce()` blocks.
- **Random walk GPS** — each tick adds a tiny random delta. Over time, vehicles wander around the NYC area realistically.
- **Schema envelope** — required for Kafka Connect JDBC Sink to map JSON fields to PostgreSQL columns without a Schema Registry.
- **`interval = 1.0 / EVENTS_PER_SEC`** — the sleep ensures all 50 vehicles emit at the configured rate, not as fast as possible.

---

## Alerts Processor

**File:** `alerts-processor/processor.py`

### Overall Structure

```python
# ── 1. Connections ────────────────────────────────────────────────────
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    group_id=KAFKA_GROUP_ID,
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

r = redis.Redis(
    host=REDIS_HOST, port=6379,
    password=REDIS_PASSWORD or None,
    decode_responses=True
)

pg_conn = psycopg2.connect(
    host=DB_HOST, port=5432, dbname=DB_NAME,
    user=DB_USER, password=DB_PASSWORD
)
pg_conn.autocommit = True

# ── 2. Main event loop ────────────────────────────────────────────────
for message in consumer:
    envelope = message.value()

    # Handle both schema-wrapped and plain JSON
    payload = envelope.get("payload", envelope)
    vehicle_id = payload["vehicle_id"]

    # Always update live cache (every message)
    r.setex(
        f"fleet:live:{vehicle_id}",
        300,            # 5-minute TTL
        json.dumps(payload)
    )

    # Evaluate alert rules
    alerts = evaluate_rules(payload)

    for alert in alerts:
        # Publish alert to Kafka (Kafka Connect sinks to PostgreSQL)
        producer.send(ALERTS_TOPIC, value=make_alert_envelope(alert))

        # Also write directly to PostgreSQL (belt-and-suspenders)
        cursor = pg_conn.cursor()
        cursor.execute("""
            INSERT INTO alerts (id, alert_type, severity, vehicle_id,
                                segment_id, message, created_at)
            VALUES (%s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (id) DO NOTHING
        """, (
            str(uuid.uuid4()),
            alert["alert_type"],
            alert["severity"],
            vehicle_id,
            payload.get("road_segment_id"),
            alert["message"]
        ))

# ── 3. Rule engine ────────────────────────────────────────────────────
def evaluate_rules(payload: dict) -> list:
    alerts = []
    speed   = payload.get("speed_kmh", 0)
    temp    = payload.get("engine_temp_c", 0)
    battery = payload.get("battery_level", 100)
    status  = payload.get("status", "active")
    vid     = payload.get("vehicle_id", "unknown")

    if speed > 80:
        alerts.append({
            "alert_type": "speeding",
            "severity": "warning",
            "message": f"Vehicle {vid} speeding at {speed:.1f} km/h"
        })
    if temp > 100:
        alerts.append({
            "alert_type": "overheating",
            "severity": "critical",
            "message": f"Engine temperature {temp:.1f}°C exceeds 100°C threshold"
        })
    if battery < 15:
        alerts.append({
            "alert_type": "low_battery",
            "severity": "warning",
            "message": f"Battery at {battery:.1f}% — below 15% threshold"
        })
    if status == "maintenance":
        alerts.append({
            "alert_type": "maintenance_required",
            "severity": "info",
            "message": f"Vehicle {vid} flagged for maintenance"
        })
    return alerts
```

### Key Design Decisions

- **`for message in consumer`** — the KafkaConsumer iterator is infinite. The loop processes one message at a time, which is appropriate for a low-throughput alert rule engine.
- **`payload = envelope.get("payload", envelope)`** — defensive fallback so the processor handles both schema-wrapped messages (from simulator) and raw JSON (future producers).
- **`pg_conn.autocommit = True`** — each INSERT is immediately committed. No transaction management needed since each alert is independent.
- **`ON CONFLICT (id) DO NOTHING`** — if the processor crashes and reprocesses messages, duplicate alert IDs are silently ignored.
- **Belt-and-suspenders** — alerts go to both Kafka (for Kafka Connect sink) and directly to PostgreSQL. This ensures alerts appear in the API even if Kafka Connect is temporarily down.

---

## FastAPI Service

**File:** `api/main.py`

### Startup and Database Initialization

```python
@app.on_event("startup")
async def startup_event():
    """Called once when the FastAPI process starts."""

    # ── Wait for PostgreSQL to be ready (retry loop) ──
    for attempt in range(10):
        try:
            conn = get_db_connection()
            conn.close()
            logger.info(f"PostgreSQL connected on attempt {attempt + 1}")
            break
        except Exception as e:
            logger.warning(f"DB not ready (attempt {attempt+1}/10): {e}")
            if attempt == 9:
                raise
            time.sleep(5)

    # ── Run schema initialization ──
    with open("init_db.sql") as f:
        sql = f.read()
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    logger.info("Database schema initialized")

    # ── Connect to Redis ──
    global redis_client
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=int(REDIS_PORT),
        password=REDIS_PASSWORD or None,
        decode_responses=True,
        socket_timeout=5
    )
    redis_client.ping()
    logger.info(f"Redis connected at {REDIS_HOST}")
```

**Why retry logic?** ECS starts all tasks nearly simultaneously. The API task may start before PostgreSQL's RDS instance finishes its boot cycle. 10 attempts × 5 seconds = 50 seconds of grace period.

### Connection Helper

```python
def get_db_connection():
    """
    Create a new psycopg2 connection per call.
    FastAPI handles requests concurrently but psycopg2 connections
    are NOT thread-safe — each request gets its own connection.
    """
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        cursor_factory=RealDictCursor  # rows returned as dicts, not tuples
    )
```

**Production note:** Replace with a connection pool (`psycopg2.pool.ThreadedConnectionPool` or `asyncpg` with SQLAlchemy async) to avoid connection overhead on every request.

### Fleet Live Endpoint

```python
@app.get("/fleet/live")
async def get_fleet_live():
    """
    Read all vehicle live positions from Redis.
    Redis is the single source of truth for real-time state.
    """
    try:
        # KEYS is O(N) where N = number of keys in Redis.
        # With 50 vehicles, this is instant.
        # For 10k+ vehicles, use SCAN cursor instead.
        keys = redis_client.keys("fleet:live:*")
        if not keys:
            return {"count": 0, "vehicles": []}

        # MGET fetches all values in one round-trip
        values = redis_client.mget(keys)
        vehicles = [json.loads(v) for v in values if v is not None]

        return {"count": len(vehicles), "vehicles": vehicles}
    except redis.RedisError as e:
        logger.error(f"Redis error: {e}")
        raise HTTPException(status_code=503, detail="Cache unavailable")
```

### Stats Overview Endpoint

```python
@app.get("/stats/overview")
async def get_stats_overview():
    """
    Aggregate KPIs from PostgreSQL and Redis.
    Each metric is a separate query — could be batched in production.
    """
    with get_db_connection() as conn:
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) FROM vehicle_events")
        total_events = cur.fetchone()["count"]

        cur.execute("SELECT COUNT(*) FROM congestion_snapshots")
        total_snapshots = cur.fetchone()["count"]

        cur.execute("""
            SELECT COUNT(DISTINCT vehicle_id)
            FROM vehicle_events
            WHERE timestamp > NOW() - INTERVAL '1 hour'
        """)
        active_vehicles = cur.fetchone()["count"]

        cur.execute("""
            SELECT COUNT(*) FROM alerts
            WHERE created_at > NOW() - INTERVAL '1 hour'
        """)
        alerts_last_hour = cur.fetchone()["count"]

        cur.execute("""
            SELECT COUNT(DISTINCT segment_id)
            FROM congestion_snapshots
            WHERE recorded_at > NOW() - INTERVAL '10 minutes'
              AND avg_speed < 30
        """)
        hotspots = cur.fetchone()["count"]

    # Redis count
    live_cache_size = len(redis_client.keys("fleet:live:*"))

    return {
        "total_events":    total_events,
        "total_snapshots": total_snapshots,
        "active_vehicles": active_vehicles,
        "alerts_last_hour": alerts_last_hour,
        "hotspots":        hotspots,
        "live_cache_size": live_cache_size
    }
```

---

## Database Schema

**File:** `api/init_db.sql`

### Schema Design

```sql
-- ── Extension ────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "pgcrypto";  -- for gen_random_uuid()

-- ── Core tables ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id   TEXT PRIMARY KEY,
    model        TEXT NOT NULL,
    year         INTEGER,
    plate        TEXT,
    status       TEXT DEFAULT 'active',
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS vehicle_events (
    id              BIGSERIAL PRIMARY KEY,
    vehicle_id      TEXT NOT NULL REFERENCES vehicles(vehicle_id),
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    speed_kmh       DOUBLE PRECISION,
    battery_level   DOUBLE PRECISION,
    engine_temp_c   DOUBLE PRECISION,
    road_segment_id TEXT,
    status          TEXT,
    timestamp       TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_type  TEXT NOT NULL,
    severity    TEXT NOT NULL CHECK (severity IN ('info','warning','critical')),
    vehicle_id  TEXT,
    segment_id  TEXT,
    message     TEXT,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS congestion_snapshots (
    id            BIGSERIAL PRIMARY KEY,
    segment_id    TEXT NOT NULL,
    avg_speed     DOUBLE PRECISION,
    vehicle_count INTEGER,
    window_start  TIMESTAMPTZ,
    window_end    TIMESTAMPTZ,
    recorded_at   TIMESTAMPTZ DEFAULT NOW()
);

-- ── Indexes ────────────────────────────────────────────────────────────
-- Telemetry queries (vehicle_id + time range)
CREATE INDEX IF NOT EXISTS idx_ve_vehicle_time
    ON vehicle_events(vehicle_id, timestamp DESC);

-- Alert queries (time-based listing)
CREATE INDEX IF NOT EXISTS idx_alerts_time
    ON alerts(created_at DESC);

-- Alert queries (per-vehicle)
CREATE INDEX IF NOT EXISTS idx_alerts_vehicle
    ON alerts(vehicle_id, created_at DESC);

-- Congestion (segment + recency)
CREATE INDEX IF NOT EXISTS idx_congestion_segment_time
    ON congestion_snapshots(segment_id, recorded_at DESC);

-- ── Seed data ─────────────────────────────────────────────────────────
-- 50 vehicles (VH-0000 through VH-0049)
INSERT INTO vehicles (vehicle_id, model, year, plate)
SELECT
    'VH-' || LPAD(n::text, 4, '0'),
    (ARRAY['Tesla Model 3','Ford Transit','Toyota Camry','BMW 3 Series'])[1 + (n % 4)],
    2020 + (n % 5),
    CHR(65 + (n % 26)) || CHR(65 + ((n/26) % 26)) || '-' || LPAD((n*37 % 1000)::text, 3, '0')
FROM generate_series(0, 49) AS n
ON CONFLICT (vehicle_id) DO NOTHING;
```

### Why `IF NOT EXISTS` Everywhere?

The API runs `init_db.sql` on **every startup** (not just first run). `IF NOT EXISTS` and `ON CONFLICT DO NOTHING` make the script idempotent — safe to run 1000 times with identical results.

### Why `gen_random_uuid()` for Alerts?

The `alerts` table uses UUID primary keys (not `BIGSERIAL`). Alerts are produced by the `alerts-processor` which generates the UUID before inserting. This allows the `ON CONFLICT (id) DO NOTHING` deduplication on reprocessing without a sequence query.

---

## Kafka Startup Script

**File:** `kafka-broker/kafka-start.sh`

### Annotated Walkthrough

```bash
#!/bin/bash
set -e    # Exit immediately on any error

KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
CONFIG_DIR=${KAFKA_HOME}/config/kraft
CONFIG_FILE=${CONFIG_DIR}/server.properties

# ── 1. Resolve the advertised address ───────────────────────────────
# CRITICAL: This must be a hostname resolvable by ALL clients.
# ECS Service Connect alias "kafka" resolves from any container in the cluster.
# Do NOT use the container IP (ephemeral, changes on restart).
# Do NOT use the old Cloud Map hostname (kafka.urbanmove-prod.local).
CONTAINER_IP=$(hostname -i 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")
ADVERTISED="PLAINTEXT://kafka:9092"
echo "[kafka-start] Container IP: ${CONTAINER_IP}, advertised.listeners: ${ADVERTISED}"

# ── 2. Generate server.properties ───────────────────────────────────
mkdir -p ${CONFIG_DIR} ${LOG_DIR}
cat > ${CONFIG_FILE} <<EOF
node.id=${NODE_ID}
process.roles=${PROCESS_ROLES}
controller.quorum.voters=${CONTROLLER_VOTERS}
listeners=${LISTENERS}
advertised.listeners=${ADVERTISED}     # ← The critical setting
...
EOF

# ── 3. Format KRaft storage (idempotent) ────────────────────────────
# --ignore-formatted skips formatting if storage was already formatted.
# This allows the same log directory to survive container restarts.
CLUSTER_ID=$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)
${KAFKA_HOME}/bin/kafka-storage.sh format \
    -t ${CLUSTER_ID} -c ${CONFIG_FILE} --ignore-formatted 2>&1 || true

# ── 4. Start broker in background ───────────────────────────────────
${KAFKA_HOME}/bin/kafka-server-start.sh ${CONFIG_FILE} &
KAFKA_PID=$!

# ── 5. Health-check loop ─────────────────────────────────────────────
# Wait until the broker accepts connections before creating topics.
# Uses the container IP (not "kafka") because the Service Connect proxy
# may not be ready yet for self-connections.
until ${KAFKA_HOME}/bin/kafka-topics.sh \
    --bootstrap-server ${CONTAINER_IP}:9092 --list >/dev/null 2>&1; do
    sleep 2; WAIT=$((WAIT+2))
    [ $WAIT -ge 120 ] && break
done

# ── 6. Create topics ─────────────────────────────────────────────────
# KAFKA_CREATE_TOPICS format: "topic:partitions:replication,..."
IFS=',' read -ra TOPICS <<< "${CREATE_TOPICS}"
for TOPIC_DEF in "${TOPICS[@]}"; do
    IFS=':' read -ra PARTS <<< "${TOPIC_DEF}"
    TNAME="${PARTS[0]}"; TPARTS="${PARTS[1]:-3}"; TREP="${PARTS[2]:-1}"
    # Compact cleanup policy for Kafka Connect internal topics
    EXTRA=""
    for ct in $_connect-configs _connect-offsets _connect-status; do
        [ "$TNAME" = "$ct" ] && EXTRA="--config cleanup.policy=compact"
    done
    ${KAFKA_HOME}/bin/kafka-topics.sh \
        --bootstrap-server ${CONTAINER_IP}:9092 \
        --create --if-not-exists \
        --topic "$TNAME" --partitions "$TPARTS" --replication-factor "$TREP" \
        ${EXTRA} 2>&1 || true   # || true: don't fail if topic already exists
done

# ── 7. Wait on broker ────────────────────────────────────────────────
# "wait $PID" blocks until the background kafka-server-start.sh exits.
# If Kafka crashes, this script exits and ECS restarts the container.
wait ${KAFKA_PID}
```

---

## Terraform: Networking

**File:** `aws/terraform/vpc.tf`

### VPC and Subnet Declaration

```hcl
resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr          # "10.0.0.0/16"
  enable_dns_support   = true                  # needed for RDS/ElastiCache hostnames
  enable_dns_hostnames = true
  tags = { Name = "${local.name_prefix}-vpc" }
}

# count = 2 creates TWO subnets (one per AZ)
resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = var.public_subnet_cidrs[count.index]   # [0] and [1]
  availability_zone       = local.azs[count.index]                 # us-east-1a, us-east-1b
  map_public_ip_on_launch = true    # ALB gets a public IP automatically
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = var.private_subnet_cidrs[count.index]
  availability_zone = local.azs[count.index]
  # No public IP — all outbound via NAT Gateway
}
```

### NAT Gateway — Why Only One?

```hcl
# Single NAT in public-1 (us-east-1a)
resource "aws_nat_gateway" "nat" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id
}

# Both private subnets route through the same NAT
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.nat.id
  }
}
```

A single NAT Gateway means if `us-east-1a` fails, tasks in `us-east-1b` lose outbound internet. For high availability, create one NAT per AZ. The trade-off here is cost (~$30/month per NAT Gateway).

---

## Terraform: Self-Hosted Kafka

**File:** `aws/terraform/msk.tf`

```hcl
# The local value used by all other services to connect to Kafka
locals {
  msk_bootstrap = "kafka:9092"   # ECS Service Connect DNS alias
}

# ── Kafka task definition ─────────────────────────────────────────────
resource "aws_ecs_task_definition" "kafka" {
  family                   = "${local.name_prefix}-kafka"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.kafka_cpu     # 1024
  memory                   = var.kafka_memory  # 2048

  container_definitions = jsonencode([{
    name  = "kafka"
    image = "${aws_ecr_repository.kafka_broker.repository_url}:latest"

    portMappings = [{
      name          = "kafka-plaintext"   # referenced by Service Connect
      containerPort = 9092
      protocol      = "tcp"
    }]

    environment = [
      { name = "KAFKA_NODE_ID",              value = "1" },
      { name = "KAFKA_PROCESS_ROLES",        value = "broker,controller" },
      { name = "KAFKA_LISTENERS",            value = "PLAINTEXT://:9092,CONTROLLER://:9093" },
      { name = "KAFKA_CREATE_TOPICS",
        value = join(",", [
          "urbanmove.vehicle.telemetry:3:1",
          "urbanmove.alerts:3:1",
          "urbanmove.congestion:3:1",
          "urbanmove.traffic.events:3:1",
          "_connect-configs:1:1",
          "_connect-offsets:25:1",
          "_connect-status:5:1"
        ])
      }
    ]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"  = "/urbanmove/prod/kafka"
        "awslogs-region" = var.aws_region
        "awslogs-stream-prefix" = "kafka"
      }
    }
  }])
}

# ── Kafka ECS service with Service Connect ────────────────────────────
resource "aws_ecs_service" "kafka" {
  name            = "${local.name_prefix}-kafka"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.kafka.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs.id]
    assign_public_ip = false   # NAT provides outbound access
  }

  # Service Connect makes "kafka" resolvable on port 9092 cluster-wide
  service_connect_configuration {
    enabled   = true
    namespace = aws_service_discovery_private_dns_namespace.main.arn

    service {
      port_name = "kafka-plaintext"
      client_alias {
        port     = 9092
        dns_name = "kafka"   # ← the magic alias
      }
    }
  }
}
```

---

## Terraform: ECS Services

**File:** `aws/terraform/ecs.tf`

### ECS Cluster

```hcl
resource "aws_ecs_cluster" "main" {
  name = "${local.name_prefix}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"   # enables per-container CloudWatch metrics
  }
}
```

### Service Connect Namespace

```hcl
# Creates a private DNS namespace for ECS Service Connect
# All services register their aliases here
resource "aws_service_discovery_private_dns_namespace" "main" {
  name = "${local.name_prefix}.local"
  vpc  = aws_vpc.main.id
}
```

### API Service (with ALB)

```hcl
resource "aws_ecs_service" "api" {
  name            = "${local.name_prefix}-api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = var.api_desired_count   # 2 replicas

  # ALB target group attachment
  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8000
  }

  # Service Connect (lets API resolve "kafka:9092" etc.)
  service_connect_configuration {
    enabled   = true
    namespace = aws_service_discovery_private_dns_namespace.main.arn
    # No "service" block — API is a client only, not a server in the mesh
  }

  # Ensure new task is healthy before stopping old (rolling update)
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 200
}
```

### Secrets Injection Pattern

```hcl
# In the task definition container_definitions:
secrets = [
  {
    name      = "DB_PASSWORD"
    # valueFrom uses :json-key:: suffix to extract a specific JSON field
    valueFrom = "${aws_secretsmanager_secret.db.arn}:password::"
  }
]
```

The ECS execution role fetches the secret from Secrets Manager before the container starts, and injects it as the `DB_PASSWORD` environment variable. The application reads `os.getenv("DB_PASSWORD")` — it never touches Secrets Manager directly.

---

## Terraform: Variables

**File:** `aws/terraform/variables.tf`

```hcl
variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

# Validation block ensures only valid environment names are accepted
variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "prod"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Must be dev, staging, or prod"
  }
}

# List variables allow count-based iteration in resources
variable "public_subnet_cidrs" {
  description = "CIDR blocks for public subnets (one per AZ)"
  type        = list(string)
  default     = ["10.0.1.0/24", "10.0.2.0/24"]
}
```

### locals Block (in `main.tf`)

```hcl
locals {
  name_prefix = "${var.project_name}-${var.environment}"  # "urbanmove-prod"

  azs = slice(
    data.aws_availability_zones.available.names,
    0, 2   # take first 2 AZs in the region
  )

  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
}
```

`local.name_prefix` is used as the prefix for every resource name, ensuring consistent naming across all 80 resources.

---

## Terraform: Outputs

**File:** `aws/terraform/outputs.tf`

Outputs make key values available after `terraform apply` and allow them to be referenced in scripts:

```hcl
output "api_endpoint" {
  description = "Public URL of the FastAPI REST service"
  value       = "http://${aws_lb.main.dns_name}"
}

output "kafka_bootstrap_brokers" {
  description = "Kafka bootstrap address for ECS services"
  value       = local.msk_bootstrap   # "kafka:9092"
}

output "ecr_login_command" {
  description = "Run this to authenticate Docker to ECR"
  value = "aws ecr get-login-password --region ${var.aws_region} | docker login --username AWS --password-stdin ${data.aws_caller_identity.current.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com"
}
```

Usage:
```bash
# Get the API endpoint
terraform output api_endpoint

# Get the ECR login command and run it
$(terraform output -raw ecr_login_command)
```

---

## Docker Compose — Local Stack

**File:** `docker-compose.yml`

### Network Design

```yaml
networks:
  urbanmove-net:
    driver: bridge
    # All services join this network
    # DNS: each service is reachable by its service name
    # (kafka, postgres, redis, api, etc.)
```

### Service Dependency Chain

```yaml
services:
  kafka:
    image: apache/kafka:3.7.1
    healthcheck:
      test: ["CMD", "/opt/kafka/bin/kafka-topics.sh",
             "--bootstrap-server", "localhost:9092", "--list"]
      interval: 10s
      retries: 5

  simulator:
    depends_on:
      kafka:
        condition: service_healthy   # wait for kafka healthcheck to pass
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092

  alerts-processor:
    depends_on:
      kafka:
        condition: service_healthy
      redis:
        condition: service_healthy
      postgres:
        condition: service_healthy

  api:
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    ports:
      - "8000:8000"
```

### Key Difference: Local vs AWS

| Aspect | Local (Docker Compose) | AWS (ECS) |
|---|---|---|
| Kafka image | `apache/kafka:3.7.1` (stock) | Custom ECR image (KRaft startup script) |
| Kafka address | `kafka:29092` (container-internal) | `kafka:9092` (ECS Service Connect) |
| PostgreSQL | `postgres:15-alpine` container | RDS db.t3.micro |
| Redis | `redis:7-alpine` container | ElastiCache cache.t3.micro |
| Secrets | `.env` file | AWS Secrets Manager |
| Logs | Docker stdout | CloudWatch Logs |
| Load balancing | No ALB (direct port 8000) | ALB + 2 replicas |
| Monitoring | Prometheus + Grafana | CloudWatch |
