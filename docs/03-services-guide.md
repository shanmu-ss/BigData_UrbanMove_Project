# Services Guide

> [← Infrastructure](02-infrastructure.md) | [Data Flow →](04-data-flow.md)

---

## Table of Contents

- [Service Overview](#service-overview)
- [1. Kafka Broker](#1-kafka-broker)
- [2. Vehicle Simulator](#2-vehicle-simulator)
- [3. Alerts Processor](#3-alerts-processor)
- [4. Kafka Connect](#4-kafka-connect)
- [5. Apache Flink](#5-apache-flink)
- [6. FastAPI REST Service](#6-fastapi-rest-service)
- [7. PostgreSQL (RDS)](#7-postgresql-rds)
- [8. Redis (ElastiCache)](#8-redis-elasticache)

---

## Service Overview

```
Service               Image                 CPU    Mem    Replicas  Port
──────────────────────────────────────────────────────────────────────────
kafka-broker          kafka-broker:latest   1024m  2048m  1         9092/9093
simulator             simulator:latest      512m   1024m  1         —
alerts-processor      alerts-proc:latest    512m   1024m  1         —
kafka-connect         kafka-connect:latest  1024m  2048m  1         8083
flink-jobmanager      flink:latest          1024m  2048m  1         6123/8081
flink-taskmanager     flink:latest          1024m  2048m  1         —
api                   api:latest            512m   1024m  2         8000
──────────────────────────────────────────────────────────────────────────
PostgreSQL RDS        aws-managed           db.t3.micro     1       5432
Redis ElastiCache     aws-managed           cache.t3.micro  1       6379
```

---

## 1. Kafka Broker

**Image:** `kafka-broker/Dockerfile` → `apache/kafka:3.7.1`
**ECS service:** `urbanmove-prod-kafka`
**DNS alias:** `kafka:9092` (ECS Service Connect)

### What It Does

Apache Kafka 3.7.1 running in **KRaft mode** — no ZooKeeper. Acts as the central message bus: all telemetry, alerts, and congestion events flow through it.

### KRaft Mode

```
Traditional Kafka (pre-3.3):
  Broker ←→ ZooKeeper cluster (handles leader election, topic metadata)
  Requires separate 3-node ZooKeeper ensemble

KRaft Mode (Kafka 3.3+, used here):
  Broker also acts as Raft controller
  Built-in consensus, no external dependency
  Single process: simpler ops, faster startup, smaller footprint
```

### Startup Script (`kafka-start.sh`)

```bash
# Phase 1: Write server.properties from ECS env vars
CONTAINER_IP=$(hostname -i | awk '{print $1}')    # e.g. 10.0.20.172
cat > server.properties <<EOF
node.id=1
process.roles=broker,controller
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://kafka:9092        # Service Connect alias
auto.create.topics.enable=false                    # topics created by script
EOF

# Phase 2: Format storage (idempotent)
CLUSTER_ID=$(kafka-storage.sh random-uuid)
kafka-storage.sh format -t $CLUSTER_ID -c server.properties --ignore-formatted

# Phase 3: Start broker in background, wait until ready
kafka-server-start.sh server.properties &
until kafka-topics.sh --bootstrap-server localhost:9092 --list; do sleep 2; done

# Phase 4: Create all topics with correct policies
#   Application topics: cleanup.policy=delete (72h retention)
#   Kafka Connect internal: cleanup.policy=compact (required)
kafka-topics.sh --create --if-not-exists --topic urbanmove.vehicle.telemetry ...
kafka-topics.sh --create --if-not-exists --topic _connect-offsets \
  --config cleanup.policy=compact ...
```

### Why `auto.create.topics.enable=false` Is Critical

If set to `true`, Kafka auto-creates `_connect-offsets` (and other internal topics) when Kafka Connect first references them — with the default `cleanup.policy=delete`. Kafka Connect then crashes:

```
ConfigException: Topic '_connect-offsets' ... currently has 'cleanup.policy=delete'.
Continuing would likely result in eventually losing source connector offsets.
```

Setting to `false` ensures kafka-start.sh creates all topics with the correct policy **before** any consumer starts.

### Topic Reference

| Topic | Partitions | Cleanup | Retention | Purpose |
|---|---|---|---|---|
| `urbanmove.vehicle.telemetry` | 3 | delete | 72h | All vehicle GPS + sensor events |
| `urbanmove.alerts` | 3 | delete | 72h | Anomaly alerts |
| `urbanmove.congestion` | 3 | delete | 72h | Flink aggregation output |
| `urbanmove.traffic.events` | 3 | delete | 72h | Raw traffic observations |
| `_connect-configs` | 1 | **compact** | ∞ | Connector configuration |
| `_connect-offsets` | 25 | **compact** | ∞ | Consumer offsets for Connect |
| `_connect-status` | 5 | **compact** | ∞ | Connector heartbeats |

### ECS Service Connect

```hcl
service_connect_configuration {
  service {
    port_name = "kafka-plaintext"
    client_alias {
      port     = 9092
      dns_name = "kafka"    # stable DNS for all ECS consumers
    }
  }
}
```

When Kafka restarts (new Fargate task = new IP), the Service Connect sidecar proxy updates routing automatically. All consumers continue using `kafka:9092` without reconfiguration.

---

## 2. Vehicle Simulator

**Image:** `simulator/Dockerfile`
**ECS service:** `urbanmove-prod-simulator`
**Source:** `simulator/vehicle_simulator.py`

### What It Does

Generates a continuous stream of realistic GPS and telemetry events for 50 simulated urban vehicles, publishing to Kafka at ~10 events/second.

### Vehicle Physics Model

```python
class Vehicle:
    RADIUS_KM = 15   # city radius around NYC (40.7128, -74.0060)

    def move(self):
        # Realistic speed variation (Gaussian ±3 km/h)
        self.speed = max(0.0, min(90.0, self.speed + random.gauss(0, 3)))
        # Gradual heading drift (±5° per tick)
        self.heading = (self.heading + random.gauss(0, 5)) % 360
        # Haversine-approximated position update (~1 second at current speed)
        dist_km = self.speed / 3600.0
        self.lat += dist_km * cos(radians(self.heading)) / 111.0
        self.lon += dist_km * sin(radians(self.heading)) / 111.0
        # Battery drains 0–0.05% per tick, engine temp varies ±0.5°C
        self.battery_level -= random.uniform(0, 0.05)
        self.engine_temp   += random.gauss(0, 0.5)
```

### Kafka Connect Schema Envelope

Messages are wrapped to make JDBC Sink work without a Schema Registry:

```json
{
  "schema": {
    "type": "struct",
    "name": "vehicle_telemetry",
    "fields": [
      {"field": "vehicle_id",      "type": "string"},
      {"field": "latitude",        "type": "double"},
      {"field": "speed_kmh",       "type": "double"},
      {"field": "battery_level",   "type": "double"},
      {"field": "engine_temp_c",   "type": "double"},
      {"field": "road_segment_id", "type": "string"},
      {"field": "status",          "type": "string"},
      {"field": "timestamp",       "type": "string"}
    ]
  },
  "payload": {
    "vehicle_id": "VH-0023",
    "latitude": 40.7392, "longitude": -73.9876,
    "speed_kmh": 47.3, "battery_level": 72.4,
    "engine_temp_c": 88.1, "road_segment_id": "SEG-0047",
    "status": "active",
    "timestamp": "2026-04-21T14:22:31+00:00"
  }
}
```

The `value.converter.schemas.enable=true` on the JDBC sink connector reads this envelope to determine column types.

---

## 3. Alerts Processor

**Image:** `alerts-processor/Dockerfile`
**ECS service:** `urbanmove-prod-alerts-processor`
**Source:** `alerts-processor/processor.py`
**Consumer group:** `urbanmove-alerts-processor`

### What It Does

For every telemetry message: (1) updates Redis live cache, (2) evaluates anomaly rules, (3) produces alerts to Kafka.

### Rule Engine

```python
def evaluate_rules(event) -> list[dict]:
    alerts = []
    if speed   > SPEED_LIMIT:       # 80 km/h
        alerts.append({"alert_type": "speeding",    "severity": "warning"})
    if temp    > TEMP_LIMIT:        # 100°C
        alerts.append({"alert_type": "overheating", "severity": "critical"})
    if battery < LOW_BATTERY_PCT:   # 15%
        alerts.append({"alert_type": "low_battery", "severity": "warning"})
    if status  == "maintenance":
        alerts.append({"alert_type": "maintenance", "severity": "info"})
    return alerts
```

### Redis Live Cache

```python
r.setex(f"fleet:live:{vehicle_id}", 300, json.dumps({
    "vehicle_id": vid, "latitude": lat, "longitude": lon,
    "speed_kmh": speed, "status": status,
    "road_segment_id": segment, "battery_level": battery,
    "timestamp": ts
}))
```

TTL = 300 seconds (5 minutes). If a vehicle stops transmitting, its key expires automatically.

---

## 4. Kafka Connect

**Image:** `config/kafka-connect/Dockerfile`
**ECS service:** `urbanmove-prod-kafka-connect`
**Source:** `config/kafka-connect/docker-entrypoint.sh`

### What It Does

Apache Kafka Connect in **distributed mode** with 3 JDBC Sink connectors that stream Kafka data into PostgreSQL automatically.

### Connector Map

| Connector | Source Topic | Target Table |
|---|---|---|
| `jdbc-sink-vehicle-events` | `urbanmove.vehicle.telemetry` | `vehicle_events` |
| `jdbc-sink-alerts` | `urbanmove.alerts` | `alerts` |
| `jdbc-sink-congestion` | `urbanmove.congestion` | `congestion_snapshots` |

### Startup Sequence (Critical Ordering)

```
Start connect-distributed.sh in background
    ↓
Poll REST API (http://localhost:8083/) — max 120s
    ↓
Sleep 90s: wait for Kafka consumer group election
  (group: urbanmove-connect must elect a leader before
   accepting POST /connectors without forwarding errors)
    ↓
Register 3 connectors via REST API (with retry: 5 attempts, 30s each)
    ↓
Wait for process PID
```

### Why `rest.advertised.host.name` Must Be Container IP

In distributed mode, the elected leader's REST URL is stored in `_connect-configs`. If set to a hostname that doesn't resolve from within the same container (e.g., `kafka-connect`), REST forwarding fails with `UnknownHostException`. Setting it to the container's actual IP guarantees forwarding works.

```bash
ADVERTISED_HOST=$(hostname -i | awk '{print $1}')   # e.g. 10.0.20.237
# Written to config BEFORE starting Connect
echo "rest.advertised.host.name=${ADVERTISED_HOST}" >> connect-distributed.properties
```

---

## 5. Apache Flink

**Image:** `flink-jobs/Dockerfile`
**ECS services:** `urbanmove-prod-flink-jm`, `urbanmove-prod-flink-tm`
**Source:** `flink-jobs/segment_aggregation.sql`

### Architecture

```
flink-jobmanager  — job scheduling, checkpoint coordination, Web UI (:8081)
       │ RPC :6123 (Service Connect alias: flink-jm)
flink-taskmanager — runs operators in 4 task slots, parallelism=2
```

### Flink SQL Job

1-minute tumbling windows per road segment:

```sql
CREATE TABLE telemetry (
    road_segment_id STRING,
    speed_kmh DOUBLE,
    event_ts AS TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ssXXX'),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic'     = 'urbanmove.vehicle.telemetry',
    ...
);

INSERT INTO segment_aggregates
SELECT window_start, window_end, road_segment_id AS segment_id,
       COUNT(DISTINCT vehicle_id) AS vehicle_count,
       AVG(speed_kmh)             AS avg_speed_kmh
FROM TABLE(TUMBLE(TABLE telemetry, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, road_segment_id;
```

### Checkpointing

State snapshots to S3 every 60s, EXACTLY_ONCE:
```
s3://urbanmove-prod-flink-906615255564/checkpoints/
```

---

## 6. FastAPI REST Service

**Image:** `api/Dockerfile`
**ECS service:** `urbanmove-prod-api` (×2 replicas)
**Source:** `api/main.py`
**Port:** 8000 (behind ALB)

### Endpoint Summary

| Endpoint | Source | Latency |
|---|---|---|
| `GET /health` | PostgreSQL + Redis | ~50ms |
| `GET /stats/overview` | PostgreSQL + Redis | ~100ms |
| `GET /fleet/live` | Redis | < 5ms |
| `GET /fleet/vehicle/{id}` | Redis | < 2ms |
| `GET /fleet/history/{id}` | PostgreSQL | ~20ms |
| `GET /congestion/hotspots` | PostgreSQL view | ~30ms |
| `GET /congestion/segment/{id}` | PostgreSQL | ~20ms |
| `GET /alerts/recent` | PostgreSQL | ~20ms |
| `GET /alerts/summary` | PostgreSQL | ~20ms |
| `POST /route/recommend` | PostgreSQL | ~50ms |

### ALB Health Check

```python
@app.get("/health")
def health():
    # Checks both PostgreSQL and Redis connectivity
    checks = {"postgres": "ok", "redis": "ok"}  # or "fail: ..."
    status = "ok" if all(v == "ok" for v in checks.values()) else "degraded"
    return JSONResponse({"status": status, "checks": checks},
                        status_code=200 if status == "ok" else 503)
```

The ALB deregisters a target if `/health` returns non-2xx for 3 consecutive checks (30s interval, 5s timeout).

---

## 7. PostgreSQL (RDS)

**Service:** AWS RDS `db.t3.micro`  
**Engine:** PostgreSQL 15  
**Endpoint:** `urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com:5432`

### Schema

```sql
vehicle_events       ← Kafka Connect JDBC sink (every telemetry message)
alerts               ← Kafka Connect JDBC sink (every alert)
congestion_snapshots ← Kafka Connect JDBC sink (Flink 1-min window output)
vehicles             ← Seeded: 50 vehicles (VH-0001 to VH-0050)
users                ← Seeded: 4 users (admin, operator, driver, passenger)
trips                ← Empty (for future trip booking feature)
route_recommendations← API route result cache

-- Views
vw_live_fleet         DISTINCT ON (vehicle_id) latest event per vehicle
vw_congestion_hotspots segments with avg_score > 0.5 in last 30 min
```

### Key Indexes

```sql
idx_vehicle_events_ts       ON vehicle_events(timestamp DESC)
idx_vehicle_events_vid      ON vehicle_events(vehicle_id)
idx_alerts_created          ON alerts(created_at DESC)
idx_alerts_unresolved       ON alerts(resolved) WHERE resolved = FALSE
idx_congestion_segment      ON congestion_snapshots(segment_id)
```

---

## 8. Redis (ElastiCache)

**Service:** ElastiCache `cache.t3.micro`  
**Engine:** Redis 7  
**Endpoint:** `urbanmove-prod-redis.dqlq1s.ng.0001.use1.cache.amazonaws.com:6379`  
**Auth:** None — protected by `redis-sg` security group (VPC-only)

### Key Pattern

```
fleet:live:{vehicle_id}   → JSON string, TTL=300s
```

Written by `alerts-processor` on every telemetry message. Read by FastAPI for `/fleet/live` and `/fleet/vehicle/{id}`.

### Configuration

```
maxmemory:        256mb
maxmemory-policy: allkeys-lru     (evict LRU on memory pressure)
appendonly:       yes             (persistence for crash recovery)
```

With 50 vehicles × ~500 bytes = ~25KB active set, memory is never a concern.

## Table of Contents

- [Vehicle Simulator](#vehicle-simulator)
- [Apache Kafka (KRaft)](#apache-kafka-kraft)
- [Kafka Connect](#kafka-connect)
- [Alerts Processor](#alerts-processor)
- [Apache Flink](#apache-flink)
- [FastAPI REST Service](#fastapi-rest-service)
- [PostgreSQL (RDS)](#postgresql-rds)
- [Redis (ElastiCache)](#redis-elasticache)
- [Application Load Balancer](#application-load-balancer)

---

## Vehicle Simulator

**File:** `simulator/vehicle_simulator.py`
**ECS Service:** `urbanmove-prod-simulator` (1 task)
**CPU/Memory:** 256 CPU units / 512 MB

### What It Does

The simulator is a Python process that maintains the state of 50 virtual vehicles and continuously emits telemetry events to Kafka. It acts as the data source for the entire pipeline.

### Vehicle State Machine

Each vehicle tracks:

```python
{
  "vehicle_id": "VH-0001",          # Fixed identifier
  "latitude": 40.7128,              # GPS — drifts each tick
  "longitude": -74.0060,
  "speed_kmh": 45.0,               # 0-120 km/h, random walk
  "battery_level": 85.0,           # Drains slowly over time
  "engine_temp_c": 75.0,           # Climbs with speed, cools at idle
  "road_segment_id": "SEG-0023",   # Random segment from pool of 100
  "status": "active",              # active / maintenance / idle
  "timestamp": "2026-04-21T..."
}
```

### Kafka Message Format

Messages are wrapped in a **Kafka Connect schema envelope** so Kafka Connect's JDBC sink can deserialize them without a separate Schema Registry:

```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {"field": "vehicle_id",     "type": "string"},
      {"field": "latitude",       "type": "float64"},
      {"field": "longitude",      "type": "float64"},
      {"field": "speed_kmh",      "type": "float64"},
      {"field": "battery_level",  "type": "float64"},
      {"field": "engine_temp_c",  "type": "float64"},
      {"field": "road_segment_id","type": "string"},
      {"field": "status",         "type": "string"},
      {"field": "timestamp",      "type": "string"}
    ],
    "optional": false,
    "name": "vehicle_telemetry"
  },
  "payload": {
    "vehicle_id": "VH-0001",
    "latitude": 40.7128,
    ...
  }
}
```

### Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Broker address |
| `NUM_VEHICLES` | `50` | Number of simulated vehicles |
| `EVENTS_PER_SECOND` | `10` | Total events/second across all vehicles |
| `CENTER_LAT` | `40.7128` | NYC center latitude |
| `CENTER_LON` | `-74.0060` | NYC center longitude |

### ECS Task Definition (key parts)

```hcl
container_definitions = [{
  name  = "simulator"
  image = "${ecr_registry}/urbanmove-prod/simulator:latest"
  environment = [
    { name = "KAFKA_BOOTSTRAP_SERVERS", value = "kafka:9092" },
    { name = "NUM_VEHICLES",            value = "50" },
    { name = "EVENTS_PER_SECOND",       value = "10" }
  ]
  logConfiguration = {
    logDriver = "awslogs"
    options = {
      awslogs-group  = "/urbanmove/prod/ecs/simulator"
      awslogs-region = "us-east-1"
    }
  }
}]
```

---

## Apache Kafka (KRaft)

**File:** `kafka-broker/kafka-start.sh`, `kafka-broker/Dockerfile`
**ECS Service:** `urbanmove-prod-kafka` (1 task)
**CPU/Memory:** 1024 CPU units / 2048 MB
**Base Image:** `apache/kafka:3.7.1`

### KRaft Mode — No ZooKeeper

Traditional Kafka required a separate ZooKeeper ensemble for metadata management. KRaft (Kafka Raft Metadata) eliminates this:

```
Old:  ZooKeeper cluster (3 nodes) + Kafka broker (3+ nodes)
New:  Kafka broker (1 node) with combined broker+controller roles
```

This allows a single-node Kafka deployment suitable for development/low-throughput production.

### Startup Script Walkthrough

`kafka-start.sh` performs these steps at container start:

1. **Generate server.properties** from environment variables
2. **Format KRaft storage** with a random cluster UUID (idempotent — skips if already formatted)
3. **Start the broker** in background (`kafka-server-start.sh`)
4. **Wait up to 120 seconds** for the broker to accept connections
5. **Create all topics** from the `KAFKA_CREATE_TOPICS` env var
6. **Wait** on the broker process (`wait $KAFKA_PID`)

### Advertised Listeners — Critical Config

```bash
# The broker tells clients what address to reconnect to after bootstrap.
# Must match what clients can resolve — the ECS Service Connect alias.
ADVERTISED="PLAINTEXT://kafka:9092"
```

If this is wrong (e.g. set to container IP or old Cloud Map hostname), clients will:
1. Connect to `kafka:9092` successfully (bootstrap)
2. Receive metadata saying "reconnect to {wrong-address}"
3. Fail on all subsequent requests

This was the root cause of the `alerts-processor` failure fixed in this deployment.

### server.properties (generated)

```properties
node.id=1
process.roles=broker,controller
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://kafka:9092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=/opt/kafka/logs
auto.create.topics.enable=false
default.replication.factor=1
min.insync.replicas=1
num.partitions=3
log.retention.hours=72
offsets.topic.replication.factor=1
group.initial.rebalance.delay.ms=0
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
```

### Topics Created at Startup

| Topic | Partitions | Replication | Cleanup Policy |
|---|---|---|---|
| `urbanmove.vehicle.telemetry` | 3 | 1 | delete (72h) |
| `urbanmove.alerts` | 3 | 1 | delete |
| `urbanmove.congestion` | 3 | 1 | delete |
| `urbanmove.traffic.events` | 3 | 1 | delete |
| `_connect-configs` | 1 | 1 | **compact** |
| `_connect-offsets` | 25 | 1 | **compact** |
| `_connect-status` | 5 | 1 | **compact** |

Connect internal topics (`_connect-*`) use **compact** cleanup — only the latest value per key is retained. This allows Kafka Connect to recover its offset state after restarts.

### ECS Service Connect

```hcl
service_connect_configuration {
  enabled   = true
  namespace = aws_service_discovery_private_dns_namespace.main.arn
  service {
    port_name = "kafka-plaintext"
    client_alias {
      port     = 9092
      dns_name = "kafka"   # resolvable by all services in the cluster
    }
  }
}
```

A sidecar container (`ecs-service-connect-*`) runs alongside Kafka and acts as a proxy. All traffic to `kafka:9092` flows through this proxy, which always knows the current healthy Kafka task endpoint.

---

## Kafka Connect

**ECS Service:** `urbanmove-prod-kafka-connect` (1 task)
**CPU/Memory:** 512 CPU units / 1024 MB (Terraform default 1024/2048)
**Base Image:** Custom image with Confluent JDBC plugin

### What It Does

Kafka Connect is a **framework** for running connectors — plugins that read from or write to external systems without writing application code. UrbanMove uses three **JDBC Sink** connectors that read from Kafka topics and write directly to PostgreSQL tables.

### Connectors

#### `jdbc-sink-vehicle-events`

```json
{
  "name": "jdbc-sink-vehicle-events",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "tasks.max": "3",
    "topics": "urbanmove.vehicle.telemetry",
    "connection.url": "jdbc:postgresql://{RDS_HOST}:5432/urbanmove",
    "connection.user": "urbanmove",
    "connection.password": "${DB_PASSWORD}",
    "auto.create": "false",
    "auto.evolve": "false",
    "insert.mode": "insert",
    "table.name.format": "vehicle_events",
    "pk.mode": "none",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "true",
    "transforms": "unwrap",
    "transforms.unwrap.type": "org.apache.kafka.connect.transforms.ExtractField$Value",
    "transforms.unwrap.field": "payload"
  }
}
```

#### `jdbc-sink-alerts`

Similar config targeting `urbanmove.alerts` → `alerts` table.

#### `jdbc-sink-congestion`

Similar config targeting `urbanmove.congestion` → `congestion_snapshots` table.

### Connector Registration

Connectors are registered via Kafka Connect REST API on startup:

```bash
# Register a connector
curl -X POST http://kafka-connect:8083/connectors \
  -H "Content-Type: application/json" \
  -d @config/kafka-connect/connectors/jdbc-sink-vehicle-events.json

# Check status
curl http://kafka-connect:8083/connectors/jdbc-sink-vehicle-events/status
```

---

## Alerts Processor

**File:** `alerts-processor/processor.py`
**ECS Service:** `urbanmove-prod-alerts-processor` (1 task)
**CPU/Memory:** 256 CPU units / 512 MB

### Consumer Setup

```python
consumer = KafkaConsumer(
    "urbanmove.vehicle.telemetry",
    bootstrap_servers="kafka:9092",
    group_id="urbanmove-alerts-processor",
    auto_offset_reset="latest",       # start from latest on first start
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)
```

`group_id` ensures only one consumer in the group processes each message — even if multiple processor instances are running.

### Detection Rules

```python
def evaluate_rules(payload: dict) -> list[dict]:
    alerts = []

    if payload["speed_kmh"] > 80:
        alerts.append({
            "alert_type": "speeding",
            "severity": "warning",
            "message": f"Vehicle {vid} speeding at {speed:.1f} km/h"
        })

    if payload["engine_temp_c"] > 100:
        alerts.append({
            "alert_type": "overheating",
            "severity": "critical",
            "message": f"Engine temperature {temp:.1f}°C"
        })

    if payload["battery_level"] < 15:
        alerts.append({
            "alert_type": "low_battery",
            "severity": "warning",
            "message": f"Battery at {battery:.1f}%"
        })

    if payload["status"] == "maintenance":
        alerts.append({
            "alert_type": "maintenance_required",
            "severity": "info",
            "message": "Vehicle flagged for maintenance"
        })

    return alerts
```

### Redis Cache Update

```python
r.setex(
    f"fleet:live:{vehicle_id}",
    300,              # TTL: 5 minutes
    json.dumps({
        "vehicle_id": vehicle_id,
        "latitude": payload["latitude"],
        "longitude": payload["longitude"],
        "speed_kmh": payload["speed_kmh"],
        "status": payload["status"],
        "road_segment_id": payload["road_segment_id"],
        "battery_level": payload["battery_level"],
        "timestamp": payload["timestamp"]
    })
)
```

This runs for **every message**, not just when alerts are generated. The API's `/fleet/live` endpoint reads these keys.

### Alert Output

Alerts are:
1. Produced to `urbanmove.alerts` Kafka topic (picked up by Kafka Connect → PostgreSQL)
2. Inserted directly into PostgreSQL `alerts` table

---

## Apache Flink

**ECS Services:** `urbanmove-prod-flink-jm` + `urbanmove-prod-flink-tm`
**CPU/Memory:** 512/1024 MB (JM) + 1024/2048 MB (TM)

### JobManager

Coordinates the Flink cluster:
- Accepts job submissions
- Schedules tasks across TaskManagers
- Manages checkpoints and recovery
- Web UI on port 8081 (internal only)

### TaskManager

Executes the actual data processing:
- Reads from `urbanmove.traffic.events` Kafka topic
- Applies `segment_aggregation.sql` — windowed aggregations per road segment
- Writes output to `urbanmove.congestion` topic

### Flink SQL Job (`flink-jobs/segment_aggregation.sql`)

```sql
CREATE TABLE traffic_events (
  vehicle_id      STRING,
  road_segment_id STRING,
  speed_kmh       DOUBLE,
  timestamp       TIMESTAMP(3),
  WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic'     = 'urbanmove.traffic.events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format'    = 'json'
);

CREATE TABLE congestion_output (
  segment_id   STRING,
  avg_speed    DOUBLE,
  vehicle_count BIGINT,
  window_start TIMESTAMP(3),
  window_end   TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic'     = 'urbanmove.congestion',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format'    = 'json'
);

INSERT INTO congestion_output
SELECT
  road_segment_id,
  AVG(speed_kmh),
  COUNT(*),
  TUMBLE_START(timestamp, INTERVAL '1' MINUTE),
  TUMBLE_END(timestamp,   INTERVAL '1' MINUTE)
FROM traffic_events
GROUP BY road_segment_id, TUMBLE(timestamp, INTERVAL '1' MINUTE);
```

### Checkpointing

Flink writes state snapshots to S3 every 60 seconds:

```
s3://urbanmove-prod-flink-906615255564/checkpoints/
  ├── chk-1/
  ├── chk-2/
  └── ...
```

If the TaskManager crashes, Flink resumes from the latest checkpoint — no data loss.

---

## FastAPI REST Service

**File:** `api/main.py`
**ECS Service:** `urbanmove-prod-api` (2 tasks)
**CPU/Memory:** 512 CPU units / 1024 MB per task

### Startup Sequence

```python
@app.on_event("startup")
async def startup():
    # 1. Wait for PostgreSQL
    for attempt in range(10):
        try:
            conn = get_db_connection()
            conn.close()
            break
        except Exception:
            time.sleep(5)

    # 2. Run schema + seed data
    with open("init_db.sql") as f:
        sql = f.read()
    with get_db_connection() as conn:
        conn.cursor().execute(sql)
        conn.commit()

    # 3. Connect to Redis
    global redis_client
    redis_client = redis.Redis(host=REDIS_HOST, port=6379, password=None)
```

`init_db.sql` uses `CREATE TABLE IF NOT EXISTS` and `INSERT ... ON CONFLICT DO NOTHING` so it's safe to run on every startup (idempotent).

### Connection Configuration

```python
# PostgreSQL
DB_HOST     = os.getenv("DB_HOST")
DB_PORT     = int(os.getenv("DB_PORT", "5432"))
DB_NAME     = os.getenv("DB_NAME", "urbanmove")
DB_USER     = os.getenv("DB_USER", "urbanmove")
DB_PASSWORD = os.getenv("DB_PASSWORD")   # from Secrets Manager

# Redis
REDIS_HOST     = os.getenv("REDIS_HOST")
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None  # None = no auth
```

### Health Check

```python
@app.get("/health")
async def health():
    db_ok    = check_postgres()
    redis_ok = check_redis()
    return {
        "status": "healthy" if db_ok and redis_ok else "degraded",
        "postgres": "ok" if db_ok else "error",
        "redis":    "ok" if redis_ok else "error",
        "timestamp": datetime.utcnow().isoformat()
    }
```

The ALB uses this endpoint for health checks. If it returns non-200, the task is removed from the load balancer target group.

### All Endpoints

See [API Reference](07-api-reference.md) for full documentation.

---

## PostgreSQL (RDS)

**Resource:** RDS db.t3.micro, PostgreSQL 15.x
**Endpoint:** `urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com:5432`

### Schema

```sql
-- Core tables
CREATE TABLE vehicles (
  vehicle_id   TEXT PRIMARY KEY,
  model        TEXT,
  year         INT,
  status       TEXT DEFAULT 'active'
);

CREATE TABLE vehicle_events (
  id              BIGSERIAL PRIMARY KEY,
  vehicle_id      TEXT NOT NULL,
  latitude        DOUBLE PRECISION,
  longitude       DOUBLE PRECISION,
  speed_kmh       DOUBLE PRECISION,
  battery_level   DOUBLE PRECISION,
  engine_temp_c   DOUBLE PRECISION,
  road_segment_id TEXT,
  status          TEXT,
  timestamp       TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE alerts (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  alert_type   TEXT NOT NULL,
  severity     TEXT NOT NULL,
  vehicle_id   TEXT,
  segment_id   TEXT,
  message      TEXT,
  created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE congestion_snapshots (
  id            BIGSERIAL PRIMARY KEY,
  segment_id    TEXT NOT NULL,
  avg_speed     DOUBLE PRECISION,
  vehicle_count INT,
  recorded_at   TIMESTAMPTZ DEFAULT NOW()
);
```

### Performance Indexes

```sql
CREATE INDEX idx_vehicle_events_vehicle_id ON vehicle_events(vehicle_id);
CREATE INDEX idx_vehicle_events_timestamp  ON vehicle_events(timestamp DESC);
CREATE INDEX idx_alerts_created_at         ON alerts(created_at DESC);
CREATE INDEX idx_alerts_vehicle_id         ON alerts(vehicle_id);
CREATE INDEX idx_congestion_segment        ON congestion_snapshots(segment_id);
```

### RDS Configuration

```hcl
engine_version            = "15.4"
instance_class            = "db.t3.micro"
allocated_storage         = 20
max_allocated_storage     = 100   # auto-scale up to 100 GB
storage_type              = "gp3"
storage_encrypted         = true
backup_retention_period   = 0     # no automated backups (cost saving)
deletion_protection       = false  # allow terraform destroy
parameter_group:
  pg_stat_statements.track = "all"  # enables query statistics
```

---

## Redis (ElastiCache)

**Resource:** ElastiCache Redis 7, cache.t3.micro
**Endpoint:** `urbanmove-prod-redis.dqlq1s.ng.0001.use1.cache.amazonaws.com:6379`

### Key Schema

| Pattern | Value | TTL | Writer | Reader |
|---|---|---|---|---|
| `fleet:live:{vehicle_id}` | JSON payload | 300s | alerts-processor | FastAPI |

### Memory Policy

```
maxmemory-policy = allkeys-lru
```

When Redis approaches its memory limit, it evicts the least-recently-used key regardless of TTL. This ensures the cache never runs out of memory and always keeps the freshest data.

### Configuration

```hcl
engine               = "redis"
engine_version       = "7.0"
node_type            = "cache.t3.micro"
num_cache_clusters   = 1
at_rest_encryption_enabled  = true
transit_encryption_enabled  = false  # no TLS (within VPC)
auth_token                   = null  # no password (VPC-secured)
```

### Why No Auth Token?

Redis auth tokens require `transit_encryption_enabled = true` (TLS). Adding TLS requires application changes (redis-py SSL config). Since Redis is in a private subnet accessible only via security group `redis-sg`, the VPC itself provides the security boundary. This is an acceptable trade-off for a development/demo deployment.

---

## Application Load Balancer

**Resource:** ALB, internet-facing
**DNS:** `urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com`

### Configuration

```hcl
internal                   = false  # internet-facing
enable_deletion_protection = false
subnets                    = [public-1, public-2]  # 2 AZs
security_groups            = [alb-sg]
```

### Target Group

```hcl
port              = 8000
protocol          = "HTTP"
target_type       = "ip"         # Fargate uses IP targets
health_check = {
  path                = "/health"
  healthy_threshold   = 2
  unhealthy_threshold = 3
  interval            = 30
  timeout             = 5
}
```

### HTTP Listener

```hcl
port     = 80
protocol = "HTTP"
default_action = {
  type             = "forward"
  target_group_arn = aws_lb_target_group.api.arn
}
```

### Request Flow

```
Client → ALB:80 → [health check passes?] → ECS API task:8000
                                    ↓
                              if unhealthy: ALB removes task from rotation,
                              ECS service health check fails → new task started
```

The ALB runs health checks every 30 seconds. A task must pass 2 consecutive checks to become healthy, and fail 3 consecutive checks to be removed. This prevents brief startup delays from causing premature task termination.
