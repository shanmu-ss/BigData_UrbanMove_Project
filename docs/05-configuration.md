# Configuration Reference

> [← Data Flow](04-data-flow.md) | [Deployment →](06-deployment-guide.md)

---

## Table of Contents

- [Terraform Variables](#terraform-variables)
- [ECS Environment Variables per Service](#ecs-environment-variables-per-service)
- [Kafka Broker Configuration](#kafka-broker-configuration)
- [Kafka Connect Connector Properties](#kafka-connect-connector-properties)
- [Redis Configuration](#redis-configuration)
- [PostgreSQL Parameter Group](#postgresql-parameter-group)
- [Docker Compose Overrides (Local Dev)](#docker-compose-overrides-local-dev)

---

## Terraform Variables

All variables are defined in `aws/terraform/variables.tf`. Override via `terraform.tfvars` or `-var` flags.

### Core Variables

| Variable | Default | Description |
|---|---|---|
| `aws_region` | `"us-east-1"` | AWS region for all resources |
| `environment` | `"prod"` | Environment tag (dev/staging/prod) |
| `project_name` | `"urbanmove"` | Prefix for all resource names |

### Network Variables

| Variable | Default | Description |
|---|---|---|
| `vpc_cidr` | `"10.0.0.0/16"` | VPC CIDR block |
| `public_subnet_cidrs` | `["10.0.1.0/24", "10.0.2.0/24"]` | Public subnet CIDRs (ALB/NAT) |
| `private_subnet_cidrs` | `["10.0.10.0/24", "10.0.20.0/24"]` | Private subnet CIDRs (ECS/RDS) |

### Database Variables

| Variable | Default | Description |
|---|---|---|
| `db_instance_class` | `"db.t3.micro"` | RDS instance size |
| `db_name` | `"urbanmove"` | PostgreSQL database name |
| `db_username` | `"urbanmove"` | PostgreSQL superuser |
| `db_allocated_storage` | `20` | Initial storage in GB |
| `db_max_allocated_storage` | `100` | Max auto-scale storage in GB |

### Cache Variables

| Variable | Default | Description |
|---|---|---|
| `redis_node_type` | `"cache.t3.micro"` | ElastiCache node type |
| `redis_engine_version` | `"7.0"` | Redis major version |

### ECS Variables

| Variable | Default | Description |
|---|---|---|
| `simulator_vehicle_count` | `50` | Number of simulated vehicles |
| `simulator_events_per_second` | `10` | Event rate per second total |
| `api_desired_count` | `2` | FastAPI replica count |

### Sizing Variables

| Variable | Default (CPU/MEM) | Service |
|---|---|---|
| `api_cpu` / `api_memory` | `512` / `1024` | FastAPI |
| `simulator_cpu` / `simulator_memory` | `256` / `512` | Simulator |
| `processor_cpu` / `processor_memory` | `256` / `512` | alerts-processor |
| `kafka_cpu` / `kafka_memory` | `1024` / `2048` | Kafka broker |
| `kafka_connect_cpu` / `kafka_connect_memory` | `512` / `1024` | Kafka Connect |
| `flink_jm_cpu` / `flink_jm_memory` | `512` / `1024` | Flink JobManager |
| `flink_tm_cpu` / `flink_tm_memory` | `1024` / `2048` | Flink TaskManager |

### Example `terraform.tfvars`

```hcl
# Scale up for heavier testing
environment                   = "prod"
simulator_vehicle_count       = 100
simulator_events_per_second   = 20
api_desired_count             = 3
api_cpu                       = 1024
api_memory                    = 2048
db_instance_class             = "db.t3.small"
redis_node_type               = "cache.t3.small"
```

---

## ECS Environment Variables per Service

### Vehicle Simulator

```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=urbanmove.vehicle.telemetry
KAFKA_TRAFFIC_TOPIC=urbanmove.traffic.events
NUM_VEHICLES=50
EVENTS_PER_SECOND=10
CENTER_LAT=40.7128
CENTER_LON=-74.0060
```

### Alerts Processor

```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=urbanmove.vehicle.telemetry
KAFKA_ALERTS_TOPIC=urbanmove.alerts
KAFKA_GROUP_ID=urbanmove-alerts-processor
REDIS_HOST=<elasticache_endpoint>
REDIS_PORT=6379
DB_HOST=<rds_endpoint>
DB_PORT=5432
DB_NAME=urbanmove
DB_USER=urbanmove
DB_PASSWORD=<from_secrets_manager>
```

### FastAPI

```bash
DB_HOST=<rds_endpoint>
DB_PORT=5432
DB_NAME=urbanmove
DB_USER=urbanmove
DB_PASSWORD=<from_secrets_manager>
REDIS_HOST=<elasticache_endpoint>
REDIS_PORT=6379
REDIS_PASSWORD=            # empty = no auth
PORT=8000
```

### Kafka Connect

```bash
BOOTSTRAP_SERVERS=kafka:9092
GROUP_ID=connect-cluster
CONFIG_STORAGE_TOPIC=_connect-configs
OFFSET_STORAGE_TOPIC=_connect-offsets
STATUS_STORAGE_TOPIC=_connect-status
KEY_CONVERTER=org.apache.kafka.connect.storage.StringConverter
VALUE_CONVERTER=org.apache.kafka.connect.json.JsonConverter
VALUE_CONVERTER_SCHEMAS_ENABLE=true
DB_HOST=<rds_endpoint>
DB_PORT=5432
DB_NAME=urbanmove
DB_USER=urbanmove
DB_PASSWORD=<from_secrets_manager>
```

### Kafka Broker

```bash
KAFKA_NODE_ID=1
KAFKA_PROCESS_ROLES=broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093
KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
KAFKA_AUTO_CREATE_TOPICS=false
KAFKA_DEFAULT_REPLICATION_FACTOR=1
KAFKA_MIN_INSYNC_REPLICAS=1
KAFKA_NUM_PARTITIONS=3
KAFKA_LOG_RETENTION_HOURS=72
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
KAFKA_CREATE_TOPICS=urbanmove.vehicle.telemetry:3:1,urbanmove.alerts:3:1,urbanmove.congestion:3:1,urbanmove.traffic.events:3:1,_connect-configs:1:1,_connect-offsets:25:1,_connect-status:5:1
```

### Flink JobManager

```bash
FLINK_ROLE=jobmanager
JOB_MANAGER_RPC_ADDRESS=flink-jm
KAFKA_BOOTSTRAP=kafka:9092
CHECKPOINT_DIR=s3://urbanmove-prod-flink-906615255564/checkpoints
```

### Flink TaskManager

```bash
FLINK_ROLE=taskmanager
JOB_MANAGER_RPC_ADDRESS=flink-jm
TASK_MANAGER_NUMBER_OF_TASK_SLOTS=4
```

---

## Kafka Broker Configuration

### server.properties Reference

| Property | Value | Description |
|---|---|---|
| `node.id` | `1` | Unique broker ID in KRaft cluster |
| `process.roles` | `broker,controller` | Combined roles (single-node KRaft) |
| `controller.quorum.voters` | `1@localhost:9093` | Controller quorum (self only) |
| `listeners` | `PLAINTEXT://:9092,CONTROLLER://:9093` | Listener addresses |
| `advertised.listeners` | `PLAINTEXT://kafka:9092` | Address clients reconnect to |
| `auto.create.topics.enable` | `false` | Prevents accidental topic creation |
| `default.replication.factor` | `1` | Single-node: replication must be 1 |
| `min.insync.replicas` | `1` | Min replicas that must ACK a write |
| `num.partitions` | `3` | Default partitions for new topics |
| `log.retention.hours` | `72` | 3 days of message retention |
| `group.initial.rebalance.delay.ms` | `0` | No delay before first rebalance |
| `transaction.state.log.replication.factor` | `1` | Required for exactly-once (not used) |
| `transaction.state.log.min.isr` | `1` | Required for exactly-once (not used) |

### Kafka Producer Settings (Simulator)

```python
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="1",              # wait for leader ACK only
    retries=3,
    batch_size=16384,      # 16 KB batch buffer
    linger_ms=10,          # wait 10ms to accumulate batch
    compression_type="gzip"
)
```

### Kafka Consumer Settings (alerts-processor)

```python
consumer = KafkaConsumer(
    "urbanmove.vehicle.telemetry",
    bootstrap_servers="kafka:9092",
    group_id="urbanmove-alerts-processor",
    auto_offset_reset="latest",      # skip history on first start
    enable_auto_commit=True,
    auto_commit_interval_ms=5000,    # commit every 5 seconds
    max_poll_records=500,            # max messages per poll
    fetch_min_bytes=1,
    fetch_max_wait_ms=100            # max wait if < fetch_min_bytes
)
```

---

## Kafka Connect Connector Properties

### Common Properties (all connectors)

```properties
connector.class=io.confluent.connect.jdbc.JdbcSinkConnector
connection.url=jdbc:postgresql://{RDS_HOST}:5432/urbanmove
connection.user=urbanmove
connection.password=${DB_PASSWORD}
auto.create=false          # don't auto-create tables
auto.evolve=false          # don't auto-alter schema
insert.mode=insert         # INSERT (not upsert)
pk.mode=none               # no primary key deduplication
batch.size=500             # insert 500 rows per JDBC batch
max.retries=10
retry.backoff.ms=3000      # wait 3s between retry attempts
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=true
```

### vehicle-events Specific

```properties
topics=urbanmove.vehicle.telemetry
table.name.format=vehicle_events
tasks.max=3                # one task per partition
```

### Connector Health Check

```bash
# List all connectors
curl http://kafka-connect:8083/connectors

# Check specific connector status
curl http://kafka-connect:8083/connectors/jdbc-sink-vehicle-events/status
# Expected: {"name":"...","connector":{"state":"RUNNING"},"tasks":[{"state":"RUNNING"},...]}

# Restart a failed task
curl -X POST http://kafka-connect:8083/connectors/jdbc-sink-vehicle-events/tasks/0/restart
```

---

## Redis Configuration

### ElastiCache Parameter Group

| Parameter | Value | Description |
|---|---|---|
| `maxmemory-policy` | `allkeys-lru` | Evict LRU keys when memory full |
| `slowlog-log-slower-than` | `10000` | Log queries taking >10ms |
| `slowlog-max-len` | `128` | Keep last 128 slow log entries |
| `latency-tracking` | `yes` | Enable latency tracking |

### Connection Settings (Python redis-py)

```python
import redis

r = redis.Redis(
    host=os.getenv("REDIS_HOST"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    password=os.getenv("REDIS_PASSWORD") or None,
    decode_responses=True,       # return strings not bytes
    socket_timeout=5,
    socket_connect_timeout=5,
    retry_on_timeout=True,
    health_check_interval=30     # keep connection alive
)
```

### Key Operations

```python
# Write (alerts-processor)
r.setex(f"fleet:live:{vehicle_id}", 300, json.dumps(data))

# Read all (FastAPI /fleet/live)
keys   = r.keys("fleet:live:*")        # blocking scan — OK for 50 vehicles
values = r.mget(keys)                   # bulk multi-get

# Read single (FastAPI /fleet/vehicle/{id})
raw = r.get(f"fleet:live:{vehicle_id}")
data = json.loads(raw) if raw else None

# Health check (FastAPI /health)
r.ping()
```

---

## PostgreSQL Parameter Group

| Parameter | Value | Description |
|---|---|---|
| `pg_stat_statements.track` | `all` | Track all SQL statements |
| `log_min_duration_statement` | `1000` | Log queries taking >1s |
| `shared_preload_libraries` | `pg_stat_statements` | Load stats extension |

### Connection Pool Settings

FastAPI uses per-request connections (no connection pool) via psycopg2:

```python
def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5,
        cursor_factory=RealDictCursor  # returns dict rows
    )
```

For production scale, replace with `psycopg2` connection pool or `asyncpg` with `asyncio`.

---

## Docker Compose Overrides (Local Dev)

### `.env` file (copy from `.env.example`)

```bash
# Kafka
KAFKA_NODE_ID=1
KAFKA_CREATE_TOPICS=urbanmove.vehicle.telemetry:3:1,...

# Simulator
NUM_VEHICLES=10             # fewer vehicles for local dev
EVENTS_PER_SECOND=5

# PostgreSQL
POSTGRES_DB=urbanmove
POSTGRES_USER=urbanmove
POSTGRES_PASSWORD=localpassword123

# Redis
REDIS_PASSWORD=             # empty for local

# API
DB_PASSWORD=localpassword123
```

### Override for dev (docker-compose.override.yml)

```yaml
version: "3.8"
services:
  simulator:
    environment:
      NUM_VEHICLES: "5"
      EVENTS_PER_SECOND: "2"
  api:
    ports:
      - "8000:8000"
    volumes:
      - ./api:/app       # hot-reload source
    command: uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### Resource Limits (docker-compose.yml)

```yaml
services:
  kafka:
    mem_limit: 2g
    cpus: "1.0"
  api:
    mem_limit: 512m
    cpus: "0.5"
  alerts-processor:
    mem_limit: 256m
    cpus: "0.25"
```
