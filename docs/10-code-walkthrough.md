# Code Walkthrough

> [← Troubleshooting](09-troubleshooting.md) | [README →](../README.md)

---

## Table of Contents

- [kafka-broker/kafka-start.sh](#kafka-brokerkafka-startsh)
- [simulator/vehicle_simulator.py](#simulatorvehicle_simulatorpy)
- [alerts-processor/processor.py](#alerts-processorprocessorpy)
- [api/main.py](#apimainpy)
- [config/kafka-connect/docker-entrypoint.sh](#configkafka-connectdocker-entrypointsh)
- [flink-jobs/segment_aggregation.sql](#flink-jobssegment_aggregationsql)
- [Terraform: vpc.tf](#terraform-vpctf)
- [Terraform: msk.tf (Kafka on ECS)](#terraform-msktf)
- [Terraform: ecs.tf (Application Services)](#terraform-ecstf)
- [Terraform: rds.tf and elasticache.tf](#terraform-rdstf-and-elasticachetf)
- [init/postgres/01_init.sql](#initpostgres01_initsql)

---

## kafka-broker/kafka-start.sh

```bash
#!/bin/bash
set -e                          # exit immediately on any error

KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
CONFIG_FILE=${KAFKA_HOME}/config/kraft/server.properties
```

**Line-by-line:**

```bash
# ── Resolve container IP ─────────────────────────────────────────────
CONTAINER_IP=$(hostname -i 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")
ADVERTISED="PLAINTEXT://kafka:9092"
```
`hostname -i` returns the container's private IP (e.g. `10.0.20.172`). However, `advertised.listeners` is set to `kafka:9092` — the ECS Service Connect alias — NOT the IP. This is intentional: clients must use the stable DNS name, not the ephemeral container IP.

```bash
# ── Generate server.properties ───────────────────────────────────────
cat > ${CONFIG_FILE} <<EOF
node.id=${NODE_ID}
process.roles=${PROCESS_ROLES}         # broker,controller (KRaft)
controller.quorum.voters=${CONTROLLER_VOTERS}  # 1@localhost:9093
listeners=${LISTENERS}                 # PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=${ADVERTISED}     # PLAINTEXT://kafka:9092
auto.create.topics.enable=${AUTO_CREATE}  # MUST be false
...
EOF
```
The `<<EOF` heredoc writes the config file dynamically. All values come from environment variables set in the ECS task definition (in `msk.tf`).

```bash
# ── Format storage (idempotent) ──────────────────────────────────────
CLUSTER_ID=$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)
${KAFKA_HOME}/bin/kafka-storage.sh format \
    -t ${CLUSTER_ID} \
    -c ${CONFIG_FILE} \
    --ignore-formatted 2>&1 || true
```
`--ignore-formatted` makes this a no-op if storage is already formatted (e.g. ECS task restarts with persistent storage). `|| true` prevents `set -e` from exiting if format returns non-zero.

```bash
# ── Start broker, wait for readiness ─────────────────────────────────
kafka-server-start.sh ${CONFIG_FILE} &   # background, save PID
KAFKA_PID=$!

until kafka-topics.sh --bootstrap-server ${CONTAINER_IP}:9092 --list; do
    sleep 2; WAIT=$((WAIT+2))
    if [ $WAIT -ge $MAX_WAIT ]; then break; fi
done
echo "[kafka-start] Broker is ready"
sleep 5   # ← stabilisation sleep (see below)
```
Bootstrap against `${CONTAINER_IP}:9092` (localhost-equivalent) — not `kafka:9092`. At this point, Service Connect may not be ready. The container's own IP is always reachable.

**Why `sleep 5` after the readiness check?**  
The `--list` readiness check passes the moment the listener socket accepts connections, but the KRaft controller epoch transition completes slightly later. Without this sleep, the very first `kafka-topics.sh --create` in the loop lands in a brief window where the broker silently rejects CreateTopic requests. The `|| true` in the script swallows the error, leaving the topic uncreated. The 5-second sleep eliminates this race.

```bash
# ── create_topic() function — verify-after-create ─────────────────────
create_topic() {
    local TNAME="$1" TPARTS="$2" TREP="$3" EXTRA_CONFIG="$4"
    local MAX_RETRIES=8 ATTEMPT=0
    while true; do
        # 1. Issue the CREATE command
        kafka-topics.sh --bootstrap-server ${CONTAINER_IP}:9092 \
            --create --if-not-exists \
            --topic "${TNAME}" ... || true

        # 2. Verify the topic actually exists (not just exit-code 0)
        if kafka-topics.sh --bootstrap-server ${CONTAINER_IP}:9092 \
                --describe --topic "${TNAME}" >/dev/null 2>&1; then
            echo "[kafka-start] Topic ${TNAME} verified OK"
            return 0
        fi

        ATTEMPT=$((ATTEMPT+1))
        [ $ATTEMPT -ge $MAX_RETRIES ] && return 1
        echo "[kafka-start] Retrying ${TNAME} (attempt ${ATTEMPT})..."
        sleep 3
    done
}
```
`kafka-topics.sh --create --if-not-exists` returns **exit code 0** in three cases: success, topic already exists, and some transient failures. Relying on exit code alone is insufficient. The `--describe` verification step confirms the topic is in the broker's metadata before proceeding.

```bash
# ── Create topics with correct cleanup.policy ─────────────────────────
COMPACT_TOPICS="_connect-configs _connect-offsets _connect-status"

for TOPIC_DEF in ${CREATE_TOPICS//,/ }; do
    TNAME, TPARTS, TREP = split by ':'
    
    EXTRA_CONFIG=""
    for ct in $COMPACT_TOPICS; do
        if [ "$TNAME" = "$ct" ]; then
            EXTRA_CONFIG="--config cleanup.policy=compact"
            break
        fi
    done
    
    create_topic "${TNAME}" "${TPARTS}" "${TREP}" "${EXTRA_CONFIG}" || true
done
```
The inner `for ct` loop checks if the topic name is in `COMPACT_TOPICS`. If so, it adds `--config cleanup.policy=compact`. This is critical for `_connect-offsets` — without compact, Kafka Connect crashes on startup with `ConfigException`.

---

## simulator/vehicle_simulator.py

### Producer Setup

```python
def build_producer(retries=20) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,  # kafka:9092
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",        # wait for all in-sync replicas to acknowledge
                retries=3,         # retry on transient errors
                linger_ms=10,      # batch messages for 10ms before sending
                batch_size=16384,  # max batch size in bytes (16KB)
            )
            return producer
        except NoBrokersAvailable:
            time.sleep(5)    # retry on Kafka not ready
```

`acks="all"` ensures durability: the producer waits for all ISR replicas to confirm. With single-broker, this is equivalent to `acks=1` but is best practice.

### Vehicle Physics

```python
def move(self):
    # Speed: bounded Gaussian random walk (0–90 km/h)
    self.speed = max(0.0, min(90.0, self.speed + random.gauss(0, 3)))
    
    # Heading: gradual drift ±5° per tick
    self.heading = (self.heading + random.gauss(0, 5)) % 360
    
    # Position: haversine-approximate update
    # dist_km = speed (km/h) × time (1/3600 h) = meters traveled
    dist_km = self.speed / 3600.0
    # 1 degree latitude ≈ 111 km; longitude correction via cos(lat) omitted
    self.lat += dist_km * math.cos(math.radians(self.heading)) / 111.0
    self.lon += dist_km * math.sin(math.radians(self.heading)) / 111.0
    
    # Battery drains monotonically (vehicles have limited range)
    self.battery_level = max(5.0, min(100.0,
        self.battery_level - random.uniform(0, 0.05)))
    
    # Status derived from physics
    if self.speed < 1:
        self.status = "idle"
    elif self.engine_temp > 100:
        self.status = "maintenance"
    else:
        self.status = "active"
```

### Main Loop

```python
interval = 1.0 / EVENTS_PER_SECOND   # 100ms at 10 ev/s

while True:
    loop_start = time.monotonic()
    
    # Round-robin through vehicles (one per tick)
    vehicle = vehicles[tick % len(vehicles)]
    vehicle.move()
    
    # Publish telemetry (wrapped in schema envelope)
    producer.send(
        VEHICLE_TOPIC,
        key=vehicle.vehicle_id,             # partition assignment key
        value={"schema": TELEMETRY_SCHEMA, "payload": vehicle.telemetry_event()}
    )
    
    # Every 5th tick: also publish traffic snapshot
    if tick % 5 == 0:
        producer.send(TRAFFIC_TOPIC, key=..., value={"schema":..., "payload":...})
    
    tick += 1
    elapsed = time.monotonic() - loop_start
    time.sleep(max(0.0, interval - elapsed))   # maintain exact rate
```

The `time.sleep(max(0.0, interval - elapsed))` pattern maintains a precise `interval` regardless of processing time, compensating if one tick takes longer than usual.

---

## alerts-processor/processor.py

### Consumer Setup

```python
consumer = KafkaConsumer(
    TELEMETRY_TOPIC,                   # urbanmove.vehicle.telemetry
    bootstrap_servers=KAFKA_BOOTSTRAP,
    auto_offset_reset="latest",        # start from newest — don't replay history
    enable_auto_commit=True,           # commit offsets automatically
    group_id="urbanmove-alerts-processor",  # persistent group offset
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)
```

`auto_offset_reset="latest"` is intentional: if the processor restarts after being down, it skips missed messages. Live position caching and alert generation only makes sense for current data.

### Redis Write Pattern

```python
def update_redis(r: redis.Redis, event: dict):
    vid = event.get("vehicle_id")
    key = f"fleet:live:{vid}"
    payload = {k: event.get(k) for k in
        ["vehicle_id","latitude","longitude","speed_kmh",
         "status","road_segment_id","battery_level","timestamp"]}
    r.setex(key, 300, json.dumps(payload))  # 300s = 5 minutes TTL
```

`setex` (SET with EXpiry) atomically sets the key and its TTL in one command. This is more efficient than `SET` + `EXPIRE` (two round trips) and more correct (avoids race condition where key is set but TTL not yet applied).

### Schema Envelope Unwrapping

```python
body    = msg.value         # the raw deserialized dict
payload = body.get("payload", body) if isinstance(body, dict) else body
```

This handles two message formats:
1. **With envelope:** `{"schema": {...}, "payload": {...}}` → uses `body["payload"]`
2. **Without envelope:** `{"vehicle_id": "...", ...}` → uses `body` directly

---

## api/main.py

### Connection Pattern

```python
@contextmanager
def pg_conn():
    """Short-lived connection: open, yield, close."""
    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER,
        password=DB_PASS, dbname=DB_NAME
    )
    try:
        yield conn
    finally:
        conn.close()    # always close, even if exception
```

This is a **per-request connection pattern** — no connection pool. Acceptable for low-throughput demo; for production, use `psycopg2.pool.ThreadedConnectionPool` or `asyncpg` with SQLAlchemy's async engine.

### RealDictCursor

```python
cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("SELECT * FROM vehicle_events LIMIT 10")
rows = cur.fetchall()
# rows[0] is {"vehicle_id": "VH-0023", "latitude": 40.739, ...}
# NOT (VH-0023, 40.739, ...)   ← default tuple cursor
```

`RealDictCursor` returns each row as a Python `dict` keyed by column name. This feeds directly into the JSON response without manual tuple unpacking.

### Timestamp Serialization

```python
def to_serialisable(value):
    from decimal import Decimal
    from datetime import datetime, date
    if isinstance(value, Decimal):
        return float(value)    # psycopg2 returns DECIMAL as Decimal, not float
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value
```

PostgreSQL `DECIMAL(10,6)` columns (latitude, longitude) come back as Python `Decimal` objects, which `json.dumps` cannot serialize. This converts them to `float`. `TIMESTAMPTZ` columns come as `datetime` objects, converted to ISO 8601 strings.

### Stats Overview Query

```python
@app.get("/stats/overview")
def stats_overview():
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        # Each query fetches a single-row dict
        cur.execute("SELECT COUNT(*) AS total_events FROM vehicle_events")
        ev = cur.fetchone()
        
        cur.execute("""
            SELECT COUNT(DISTINCT vehicle_id) AS active_vehicles
            FROM vehicle_events
            WHERE timestamp::timestamptz > NOW() - INTERVAL '5 minutes'
        """)
        av = cur.fetchone()
        # timestamp is stored as TEXT (ISO 8601 string)
        # ::timestamptz casts it to a proper timestamp for comparison
    
    live_keys = len(rds().keys("fleet:live:*"))
    
    # Merge all single-row dicts into one response
    return {
        **{k: to_serialisable(v) for k, v in {**ev, **sn, **av, **al, **hs}.items()},
        "live_cache_size": live_keys
    }
```

---

## config/kafka-connect/docker-entrypoint.sh

### Critical Variable Ordering

```bash
# CORRECT: set ADVERTISED_HOST BEFORE the heredoc that uses it
ADVERTISED_HOST=$(hostname -i 2>/dev/null | awk '{print $1}' || echo "localhost")
echo "[entrypoint] Container IP: ${ADVERTISED_HOST}"

cat > "$CONFIG" <<EOF
...
rest.advertised.host.name=${ADVERTISED_HOST}   # ← uses the variable correctly
rest.advertised.port=${REST_PORT}
EOF
```

If `ADVERTISED_HOST` were set AFTER the heredoc, the variable would be empty string in the config, causing Kafka Connect's REST forwarding to fail with connection refused.

### Startup Wait Loop

```bash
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
```

`curl -sf` — `-s` silent (no progress), `-f` fail on HTTP error. Returns exit code 0 only if HTTP 200. During Kafka Connect startup, the REST API returns 503 until the worker is ready — the loop retries every 3 seconds.

### Group Coordinator Wait

```bash
# Wait for distributed group coordinator election
echo "[entrypoint] Waiting 90s for group coordinator election..."
sleep 90
```

In distributed mode with a single worker, the worker must:
1. Join the `urbanmove-connect` consumer group
2. Become the group coordinator (always, since it's the only worker)
3. Sync config from `_connect-configs` topic

Before this completes, POST /connectors succeeds but the request is forwarded to the "current leader URL" stored in `_connect-configs`. If that URL points to a dead previous task, the forward fails. The 90-second wait ensures the current worker is elected leader before we register connectors.

### Retry Logic

```bash
register_connector() {
    local NAME="$1"
    local BODY="$2"
    local MAX_RETRIES=5
    local RETRY=0

    while [ $RETRY -lt $MAX_RETRIES ]; do
        # Check if already registered
        local STATUS
        STATUS=$(curl -sf "http://localhost:${REST_PORT}/connectors/${NAME}" \
            -o /dev/null -w "%{http_code}" 2>/dev/null || echo "0")
        if [ "$STATUS" = "200" ]; then
            echo "[entrypoint] Connector '${NAME}' already registered"
            return 0
        fi
        
        # Attempt registration
        local HTTP_CODE
        HTTP_CODE=$(curl -sf -X POST "http://localhost:${REST_PORT}/connectors" \
             -H "Content-Type: application/json" \
             -d "${BODY}" \
             -o /dev/null -w "%{http_code}" 2>/dev/null || echo "0")
        
        if [ "$HTTP_CODE" = "201" ] || [ "$HTTP_CODE" = "200" ]; then
            return 0   # success
        fi
        
        RETRY=$((RETRY+1))
        sleep 30   # wait 30s before retry
    done
}
```

The `%{http_code}` flag captures only the HTTP status code (e.g. `201`) without the response body. This avoids parsing JSON in bash. `|| echo "0"` handles the case where `curl` itself fails (connection refused) — treated as HTTP code 0.

---

## flink-jobs/flink-entrypoint.sh

The Flink JM image uses a custom entrypoint that auto-submits the SQL job after the cluster is ready.

```bash
#!/bin/bash
DOCKER_EP="/docker-entrypoint.sh"

# ── TaskManager: delegate to stock Flink entrypoint ─────────
if [ "$1" = "taskmanager" ]; then
    exec "${DOCKER_EP}" taskmanager
fi
```

Both JM and TM use the same Docker image. The TM task definition passes `command: ["taskmanager"]`, causing this guard to fire and exec the stock Flink entrypoint. The JM task definition passes `command: ["jobmanager"]`, which falls through to the JM startup block.

```bash
# ── Start JM in background, wait for REST API ───────────────
"${DOCKER_EP}" jobmanager &
JM_PID=$!

until curl -sf "http://localhost:8081/overview"; do sleep 3; done
```

The JM is started in background (saving its PID). The REST API on port `8081` comes up ~20-30 seconds after the JM process starts.

```bash
# ── Wait for TaskManager to register ────────────────────────
until curl -sf "http://localhost:8081/taskmanagers" 2>/dev/null \
        | python3 -c "import json,sys; d=json.load(sys.stdin); exit(0 if d.get('taskmanagers') else 1)"; do
    sleep 5
done
```

Without a TaskManager, the SQL job would be submitted but immediately fail for lack of slots. This wait ensures at least one TM is registered before submission.

```bash
# ── Submit the SQL job ───────────────────────────────────────
"${FLINK_HOME}/bin/sql-client.sh" -f "$SQL_FILE" 2>&1
```

`sql-client.sh -f FILE` executes the SQL file in non-interactive mode. The `INSERT INTO` DML statement submits the streaming job to the JM and returns the job ID. The client exits; the job continues running in the JM/TM processes.

```bash
# ── Keep container alive ─────────────────────────────────────
wait ${JM_PID}
```

The container stays alive because we're waiting on the JM background process. If the JM exits (crash or `docker stop`), this `wait` returns and the container exits.

---

## flink-jobs/segment_aggregation.sql

### Source Table DDL — Schema Envelope Unwrapping

The simulator wraps every Kafka message in a Kafka Connect schema envelope:

```json
{ "schema": { "type": "struct", ... }, "payload": { "vehicle_id": "VH-0001", ... } }
```

If the Flink table defines top-level fields like `vehicle_id STRING`, Flink reads `NULL` for every field because the actual data is one level deeper under `"payload"`. To handle this, the source table is defined with a `payload` `ROW` field that mirrors the nested structure:

```sql
CREATE TABLE telemetry_raw (
    payload ROW<
        vehicle_id      STRING,
        road_segment_id STRING,
        speed_kmh       DOUBLE,
        latitude        DOUBLE,
        longitude       DOUBLE,
        `timestamp`     STRING,
        status          STRING,
        battery_level   DOUBLE,
        engine_temp_c   DOUBLE
    >,
    -- Processing-time attribute assigned by Flink at ingest time.
    -- Using proc_time (not event_ts) avoids watermark complexity and is
    -- resilient to any clock drift in the containerised environment.
    proc_time AS PROCTIME()
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'urbanmove.vehicle.telemetry',
    'properties.bootstrap.servers' = 'kafka:9092',  -- ECS Service Connect port (not 29092)
    'properties.group.id'          = 'flink-segment-agg',
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.fail-on-missing-field'   = 'false',
    'json.ignore-parse-errors'     = 'true'
);
```

> **Port note:** `kafka:9092` is the ECS Service Connect alias. The local Docker Compose stack uses `kafka:29092` (mapped to the EXTERNAL listener). When running on ECS, always use `9092`.

### Sink Table DDL

```sql
CREATE TABLE segment_aggregates (
    window_start  TIMESTAMP(3),
    window_end    TIMESTAMP(3),
    segment_id    STRING,
    vehicle_count BIGINT,
    avg_speed_kmh DOUBLE,
    min_speed_kmh DOUBLE,
    max_speed_kmh DOUBLE
) WITH (
    'connector'    = 'kafka',
    'topic'        = 'urbanmove.congestion',  -- Flink analytics stream
    'properties.bootstrap.servers' = 'kafka:9092',
    'format'       = 'json',
    'sink.partitioner' = 'round-robin'
);
```

`urbanmove.congestion` is the Flink computed analytics stream. It is a **separate** topic from `urbanmove.traffic.events` (raw simulator congestion events). The `congestion_snapshots` PostgreSQL table is populated from `urbanmove.traffic.events` via the `jdbc-sink-congestion` connector — not from the Flink output.

### Tumbling Window Query

```sql
INSERT INTO segment_aggregates
SELECT
    window_start,
    window_end,
    payload.road_segment_id                AS segment_id,
    COUNT(DISTINCT payload.vehicle_id)     AS vehicle_count,
    ROUND(AVG(payload.speed_kmh), 2)       AS avg_speed_kmh,
    ROUND(MIN(payload.speed_kmh), 2)       AS min_speed_kmh,
    ROUND(MAX(payload.speed_kmh), 2)       AS max_speed_kmh
FROM TABLE(
    TUMBLE(TABLE telemetry_raw, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE)
)
WHERE payload.road_segment_id IS NOT NULL
GROUP BY window_start, window_end, payload.road_segment_id;
```

`TUMBLE()` is a Flink table-valued function. It assigns each event to exactly one fixed-duration non-overlapping window. Using `DESCRIPTOR(proc_time)` (processing time) means each window closes exactly 1 minute after Flink first received messages for it — no dependency on message timestamps or watermarks. Nested fields are accessed with `payload.field_name` dot notation.

---

## Terraform: vpc.tf

### Key Decisions

```hcl
resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr        # 10.0.0.0/16 = 65,536 IPs
  enable_dns_support   = true    # enables Route53 resolver
  enable_dns_hostnames = true    # gives RDS/ElastiCache hostnames
}
```

`enable_dns_hostnames = true` is required for RDS and ElastiCache to generate readable DNS names (e.g. `urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com`).

```hcl
# Single NAT Gateway (cost optimization)
# Production: one per AZ for high availability
resource "aws_nat_gateway" "nat" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id    # only in AZ 0
}

# All private subnets route through this single NAT
resource "aws_route_table" "private" {
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.nat.id
  }
}
```

One NAT Gateway handles outbound traffic for all private subnets: ECR image pulls, CloudWatch log delivery, Secrets Manager API calls, S3 checkpoint writes.

### Security Group Design

```hcl
# ECS Security Group: broad VPC access for inter-service communication
resource "aws_security_group" "ecs" {
  ingress {
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]   # all TCP from within 10.0.0.0/16
  }
  ingress {
    from_port       = 8000
    to_port         = 8000
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]  # ALB → API
  }
}
```

The broad VPC-level inbound rule (`0–65535 from 10.0.0.0/16`) allows all ECS services to communicate on any port without managing individual rules. This is appropriate for a single-team deployment; production systems should have per-service groups.

---

## Terraform: msk.tf

```hcl
resource "aws_ecs_task_definition" "kafka" {
  container_definitions = jsonencode([{
    name  = "kafka"
    image = "${local.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com/${local.name_prefix}/kafka-broker:latest"
    
    portMappings = [
      { name = "kafka-plaintext",  containerPort = 9092 },  # for Service Connect
      { name = "kafka-controller", containerPort = 9093 }   # internal KRaft
    ]
    
    environment = [
      { name = "KAFKA_AUTO_CREATE_TOPICS", value = "false" },  # critical
      { name = "KAFKA_CREATE_TOPICS",
        value = "urbanmove.vehicle.telemetry:3:1,urbanmove.alerts:3:1,..." }
    ]
  }])
}

resource "aws_ecs_service" "kafka" {
  service_connect_configuration {
    enabled   = true
    namespace = aws_service_discovery_private_dns_namespace.main.arn
    service {
      port_name = "kafka-plaintext"
      client_alias {
        port     = 9092
        dns_name = "kafka"    # stable alias for all consumers
      }
    }
  }
}
```

The `service_connect_configuration` block registers the Kafka service in the ECS Service Connect mesh. Other services connect using `kafka:9092` regardless of which Fargate task IP Kafka runs on.

---

## Terraform: ecs.tf

### Log Configuration Helper

```hcl
locals {
  services = ["simulator", "alerts-processor", "api", "kafka-connect", "flink-jm", "flink-tm"]

  log_config = { for svc in local.services : svc => {
    logDriver = "awslogs"
    options = {
      "awslogs-group"         = "/urbanmove/${var.environment}/ecs/${svc}"
      "awslogs-region"        = var.aws_region
      "awslogs-stream-prefix" = svc
    }
  }}
}
```

This `for` expression builds a map from service name to log config object. Used as `logConfiguration = local.log_config["api"]` in each task definition, avoiding repetition.

### Secrets Injection

```hcl
# postgres password injected at task start from Secrets Manager
secrets = [
  {
    name      = "POSTGRES_PASSWORD"
    valueFrom = "${aws_secretsmanager_secret.db.arn}:password::"
  }
]
```

The `valueFrom` format is `SECRET_ARN:JSON_KEY::`. ECS retrieves the secret at task startup and injects it as an environment variable. The application sees `os.environ["POSTGRES_PASSWORD"]` — the secret value is never in the task definition or container image.

---

## Terraform: rds.tf and elasticache.tf

```hcl
# RDS: storage auto-scaling
resource "aws_db_instance" "postgres" {
  allocated_storage     = 20    # start: 20 GB
  max_allocated_storage = 100   # auto-grow up to 100 GB when > 90% full
  storage_type          = "gp3"  # better IOPS/cost than gp2
  storage_encrypted     = true   # AES-256 at rest
}
```

`max_allocated_storage = 100` with `storage_type = "gp3"` means RDS auto-scales storage without service interruption when free space drops below 10%.

```hcl
# ElastiCache: single-node (not cluster mode)
resource "aws_elasticache_replication_group" "redis" {
  num_cache_clusters         = 1
  transit_encryption_enabled = false  # no TLS within VPC
  at_rest_encryption_enabled = true   # encrypted disk (EBS)
}
```

Single-node ElastiCache with no transit encryption is appropriate since:
1. All traffic is within the VPC (security group protection)
2. `cache.t3.micro` doesn't support Redis cluster mode
3. Cost optimization: TLS adds CPU overhead on tiny instances

---

## init/postgres/01_init.sql

### Idempotent Schema Design

Every statement uses `IF NOT EXISTS` or `ON CONFLICT DO NOTHING`:

```sql
CREATE TABLE IF NOT EXISTS vehicle_events (...);    -- safe to re-run
CREATE INDEX IF NOT EXISTS idx_vehicle_events_ts ON vehicle_events(timestamp DESC);

INSERT INTO users (email, username, ...) VALUES (...)
ON CONFLICT DO NOTHING;   -- skip if user already exists

INSERT INTO vehicles (vehicle_id, vehicle_type, ...)
SELECT 'VH-' || LPAD(i::text, 4, '0'), ...
FROM generate_series(1, 50) AS i
ON CONFLICT DO NOTHING;
```

This SQL runs every time the API starts (via `_init_db_with_retry`). `IF NOT EXISTS` and `ON CONFLICT DO NOTHING` make it idempotent — multiple runs produce the same result.

### Timestamp as TEXT

```sql
CREATE TABLE vehicle_events (
    timestamp TEXT NOT NULL,   -- ISO 8601 string e.g. "2026-04-21T14:22:31+00:00"
    ...
);
```

Stored as TEXT so the JDBC Sink connector can write the raw ISO 8601 string via `setString()` without JDBC type coercion issues. Cast to `TIMESTAMPTZ` in queries:

```sql
WHERE timestamp::timestamptz > NOW() - INTERVAL '5 minutes'
```

### vw_congestion_hotspots View

```sql
CREATE OR REPLACE VIEW vw_congestion_hotspots AS
SELECT
    segment_id,
    AVG(congestion_score)       AS avg_score,     -- 0.0 to 1.0
    MAX(congestion_score)       AS max_score,
    COUNT(*)                    AS sample_count,
    MAX(timestamp::TIMESTAMPTZ) AS last_seen
FROM congestion_snapshots
WHERE timestamp::TIMESTAMPTZ > NOW() - INTERVAL '30 minutes'  -- only recent data
GROUP BY segment_id
HAVING AVG(congestion_score) > 0.5    -- only high-congestion segments
ORDER BY avg_score DESC;
```

`HAVING AVG > 0.5` post-aggregation filter. This runs efficiently with `idx_congestion_segment` (filters the 30-minute window first, then groups). The `CREATE OR REPLACE VIEW` is also idempotent.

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
