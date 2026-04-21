# Services Guide

> [← Infrastructure](02-infrastructure.md) | [Data Flow →](04-data-flow.md)

---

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
