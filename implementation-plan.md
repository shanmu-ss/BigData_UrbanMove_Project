# UrbanMove — Cloud Native Smart Mobility Platform: Complete System Design

---

## Phase 1 — Local Development Environment (Week 1–2) · $0 Cost

> **Goal:** Run the full streaming stack locally using Docker Compose before touching any cloud.
> All services mirror their cloud counterparts exactly — swap Docker Compose for EKS/GKE in Phase 2 with zero code changes.

---

### Local Stack Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     DOCKER COMPOSE  —  LOCAL DEV NETWORK                   │
│                         (urbanmove-net bridge network)                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  DATA INGESTION                                                    │    │
│  │  [Vehicle Simulator]  →  Python producer  →  Kafka:29092          │    │
│  │   50 vehicles, 10 ev/s    kafka-python          (internal)        │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                              │                                              │
│                              ▼                                              │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  KAFKA (KRaft, no ZooKeeper)        port 9092 (external)          │    │
│  │  confluentinc/cp-kafka:7.6.1        port 9101 (JMX)               │    │
│  │                                                                    │    │
│  │  Topics:                                                           │    │
│  │   urbanmove.vehicle.telemetry   (6 partitions, 7-day retention)   │    │
│  │   urbanmove.traffic.events      (3 partitions, 7-day retention)   │    │
│  │   urbanmove.alerts.congestion   (3 partitions, 1-day retention)   │    │
│  │   urbanmove.eta.updates         (3 partitions, 1-hour retention)  │    │
│  │   + 6 more (see scripts/create-topics.sh)                         │    │
│  │                                                                    │    │
│  │  Schema Registry  →  http://localhost:8081                         │    │
│  │  Kafka UI         →  http://localhost:8080                         │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                    │                     │                                  │
│                    ▼                     ▼                                  │
│  ┌───────────────────────┐  ┌───────────────────────────────────────────┐  │
│  │  APACHE FLINK          │  │  KAFKA CONNECT                           │  │
│  │  flink:1.18-java11    │  │  confluentinc/cp-kafka-connect:7.6.1     │  │
│  │                       │  │  (custom image with JDBC connector)       │  │
│  │  JobManager:8082       │  │  REST API: http://localhost:8083          │  │
│  │  TaskManager (4 slots)│  │                                           │  │
│  │                       │  │  Connectors running:                      │  │
│  │  Jobs (submit via UI  │  │  • jdbc-sink-vehicle-events               │  │
│  │  or REST API):        │  │    → vehicle_events table                 │  │
│  │  • congestion_score   │  │  • jdbc-sink-congestion-snapshots         │  │
│  │  • eta_estimator      │  │    → congestion_snapshots table           │  │
│  │  • fleet_aggregator   │  │                                           │  │
│  │                       │  │  DLQ topics for failed records            │  │
│  └───────────────────────┘  └───────────────────────────────────────────┘  │
│                    │                     │                                  │
│                    └──────────┬──────────┘                                  │
│                               ▼                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  STORAGE                                                           │    │
│  │  ┌───────────────────────┐   ┌───────────────────────────────────┐ │    │
│  │  │  PostgreSQL 15        │   │  Redis 7                          │ │    │
│  │  │  localhost:5432       │   │  localhost:6379                   │ │    │
│  │  │                       │   │                                   │ │    │
│  │  │  Tables:              │   │  Keys (set by services):          │ │    │
│  │  │  • users              │   │  • route:{segment}  (ETA cache)   │ │    │
│  │  │  • vehicles           │   │  • fleet:live       (positions)   │ │    │
│  │  │  • trips              │   │  • session:{token}  (auth)        │ │    │
│  │  │  • vehicle_events     │   │  • congestion:{seg} (scores)      │ │    │
│  │  │  • congestion_snaps   │   │                                   │ │    │
│  │  │  • alerts             │   │  maxmemory: 256mb                 │ │    │
│  │  │  • route_recommend.   │   │  policy: allkeys-lru              │ │    │
│  │  └───────────────────────┘   └───────────────────────────────────┘ │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  OBSERVABILITY                                                     │    │
│  │  Prometheus  →  http://localhost:9090   (scrapes Kafka JMX, Flink) │    │
│  │  Grafana     →  http://localhost:3000   (admin / urbanmove_grafana) │    │
│  └────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Repository File Structure (Phase 1)

```
BigDataFinalProject/
│
├── docker-compose.yml                  ← All 9 services defined here
├── .env                                ← Credentials & config (do not commit)
├── implementation-plan.md             ← This file
│
├── simulator/                          ← Vehicle telemetry producer
│   ├── Dockerfile
│   ├── requirements.txt               (kafka-python)
│   └── vehicle_simulator.py           ← 50 vehicles, GPS simulation
│
├── config/
│   ├── kafka-connect/
│   │   ├── Dockerfile                 ← Installs JDBC + S3 connectors
│   │   └── connectors/
│   │       ├── jdbc-sink-vehicle-events.json
│   │       └── jdbc-sink-congestion.json
│   │
│   ├── prometheus/
│   │   └── prometheus.yml             ← Scrape targets
│   │
│   └── grafana/
│       └── provisioning/
│           ├── datasources/
│           │   └── datasources.yml    ← Prometheus + PostgreSQL
│           └── dashboards/
│               └── dashboards.yml
│
├── init/
│   └── postgres/
│       └── 01_init.sql                ← Full schema + seed data
│
├── flink-jobs/                         ← Mount point for Flink job JARs
│
├── scripts/
│   ├── start.sh                        ← One-command startup
│   ├── create-topics.sh               ← Kafka topic provisioning
│   └── register-connectors.sh         ← Kafka Connect setup
│
└── data/
    └── kafka-connect/                  ← Local file sink output (auto-created)
```

---

### Startup Instructions

#### Prerequisites
```bash
# Required tools
docker --version          # Docker Desktop 4.x+
docker compose version    # v2.x (bundled with Docker Desktop)
```

#### Start the entire stack (one command)
```bash
# From the project root
bash scripts/start.sh
```

#### Manual step-by-step (if start.sh fails)
```bash
# Step 1 — Start core services
docker compose up -d kafka postgres redis

# Step 2 — Wait ~30s then create Kafka topics
bash scripts/create-topics.sh

# Step 3 — Start everything else
docker compose up -d

# Step 4 — Wait ~60s for Kafka Connect to load plugins, then register connectors
bash scripts/register-connectors.sh
```

---

### Service Access & Verification

| Service | URL | Credentials | What to verify |
|---|---|---|---|
| **Kafka UI** | http://localhost:8080 | None | Topics listed, simulator producing messages |
| **Flink Web UI** | http://localhost:8082 | None | JobManager running, TaskManager registered |
| **Kafka Connect** | http://localhost:8083/connectors | None | 2 connectors in RUNNING state |
| **Schema Registry** | http://localhost:8081/subjects | None | Returns `[]` (no schemas yet) |
| **Grafana** | http://localhost:3000 | admin / urbanmove_grafana | Prometheus datasource connected |
| **Prometheus** | http://localhost:9090/targets | None | All scrape targets UP |
| **PostgreSQL** | localhost:5432 | urbanmove / urbanmove_secret | Tables created, vehicle_events receiving rows |
| **Redis** | localhost:6379 | requirepass urbanmove_redis | PONG on ping |

#### Quick verification commands
```bash
# Check all containers are running
docker compose ps

# Watch simulator publishing events
docker compose logs -f simulator

# Watch Kafka Connect sinking to PostgreSQL
docker compose logs -f kafka-connect

# Count rows flowing into PostgreSQL
docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db \
  -c "SELECT COUNT(*) FROM vehicle_events;"

# Check consumer lag on vehicle telemetry topic
docker exec urbanmove-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group urbanmove-connect-cluster \
  --describe

# List Kafka topics
docker exec urbanmove-kafka kafka-topics \
  --bootstrap-server localhost:9092 --list

# Peek at live Kafka messages (raw)
docker exec urbanmove-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic urbanmove.vehicle.telemetry \
  --from-beginning --max-messages 5
```

---

### Docker Compose Services Summary

| Container | Image | Purpose | Ports |
|---|---|---|---|
| `urbanmove-kafka` | confluentinc/cp-kafka:7.6.1 | Event streaming broker (KRaft) | 9092, 9101 |
| `urbanmove-schema-registry` | confluentinc/cp-schema-registry:7.6.1 | Avro schema validation | 8081 |
| `urbanmove-kafka-connect` | Custom (JDBC + S3 plugins) | Sink events → PostgreSQL | 8083 |
| `urbanmove-kafka-ui` | provectuslabs/kafka-ui:latest | Kafka browser UI | 8080 |
| `urbanmove-flink-jm` | flink:1.18-scala_2.12-java11 | Flink JobManager + Web UI | 8082 |
| `urbanmove-flink-tm` | flink:1.18-scala_2.12-java11 | Flink TaskManager (4 slots) | — |
| `urbanmove-postgres` | postgres:15-alpine | Relational storage (Aurora proxy) | 5432 |
| `urbanmove-redis` | redis:7-alpine | Cache + session store | 6379 |
| `urbanmove-prometheus` | prom/prometheus:latest | Metrics collection | 9090 |
| `urbanmove-grafana` | grafana/grafana:latest | Dashboards | 3000 |
| `urbanmove-simulator` | Custom (Python) | Vehicle event generator | — |

---

### Data Flow (Phase 1 End-to-End)

```
Vehicle Simulator (Python)
        │  50 vehicles × 10 events/sec
        │  kafka-python producer
        ▼
Kafka Broker (KRaft)
  Topic: urbanmove.vehicle.telemetry
  Topic: urbanmove.traffic.events
        │
        ├──────────────────────────────────────────────────────┐
        │                                                      │
        ▼                                                      ▼
Kafka Connect (JDBC Sink)                        Apache Flink (submit jobs manually)
  → vehicle_events     table (PostgreSQL)          → Reads from Kafka topics
  → congestion_snapshots table (PostgreSQL)         → Computes congestion scores
                                                    → Writes to alert topics
        │
        ▼
PostgreSQL
  → Queryable via Grafana PostgreSQL datasource
  → vw_live_fleet view (latest position per vehicle)
  → vw_congestion_hotspots view (top congested segments)

Redis
  → Manually SET from services / Flink outputs
  → Used for route caching (Phase 3)

Prometheus → Grafana
  → Kafka topic message rates
  → Flink checkpoint latency
  → Container resource usage
```

---

### Phase 1 Completion Checklist

```
□ docker compose ps  →  all 11 containers Up (healthy)
□ Kafka UI shows 10+ topics created
□ Simulator logs show events being published continuously
□ Kafka Connect shows 2 connectors in RUNNING state
□ PostgreSQL vehicle_events table has rows (growing)
□ PostgreSQL congestion_snapshots table has rows (growing)
□ Grafana loads with Prometheus datasource connected
□ Flink Web UI shows 1 JobManager + 1 TaskManager registered
□ Prometheus targets page shows all scrape targets UP
```

---

### Phase Roadmap

| Phase | Environment | Cost | Status |
|---|---|---|---|
| **Phase 1** (Week 1–2) | Docker Compose locally | **$0** | ← You are here |
| Phase 2 (Week 3–5) | AWS Free Tier (EKS t3.medium, RDS t3.micro, S3) | ~$5–15/month | Pending |
| Phase 3 (Week 6) | Full AWS prod config + GKE validation | ~$50/month | Pending |

---

## Platform Overview

**Goal:** A production-grade, cloud-native platform on AWS that ingests real-time mobility data, processes it through streaming and batch pipelines, serves intelligent routing/analytics to end users, and operates with full observability, security, and disaster recovery.

---

## Architecture Layers (Top to Bottom)

---

### LAYER 0 — Data Sources (Edge / Simulated)

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
│                                                                 │
│  [IoT Sensors]   [Connected Vehicles]   [Mobile App Users]      │
│  GPS beacons     MQTT over TLS          REST / WebSocket        │
│  traffic cams    CAN bus / OBD-II       location pings          │
│  road sensors    fleet telematics       trip requests           │
│                                                                 │
│  [Public Transit GTFS]   [Weather API]   [Traffic Feeds]        │
│  stop schedules           OpenWeather    TomTom / HERE          │
└──────────────────────────────┬──────────────────────────────────┘
                               │ TLS 1.3 encrypted
                               ▼
```

**Simulation strategy (for prototype):** Python script using `faker` + `geopy` generating GPS events at 1–10Hz per vehicle, published to AWS IoT Core via MQTT.

---

### LAYER 1 — Ingestion Layer

```
┌─────────────────────────────────────────────────────────────────┐
│                      INGESTION LAYER                            │
│                                                                 │
│  ┌──────────────────┐    ┌──────────────────────────────────┐   │
│  │  AWS IoT Core    │    │       Amazon API Gateway         │   │
│  │  (MQTT broker)   │    │   (REST + WebSocket endpoints)   │   │
│  │  - Device auth   │    │   - Cognito authorizer           │   │
│  │  - cert-based    │    │   - rate limiting / throttling   │   │
│  │    mTLS          │    │   - WAF attached                 │   │
│  └────────┬─────────┘    └─────────────┬────────────────────┘   │
│           │                            │                        │
│           └────────────────────────────┘                        │
│                           │                                     │
│                           ▼                                     │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │         Apache Kafka  (on EKS via Strimzi Operator)      │   │
│  │                                                          │   │
│  │  Topics:                                                 │   │
│  │  • urbanmove.vehicle.telemetry   (24 partitions)         │   │
│  │  • urbanmove.traffic.events      (12 partitions)         │   │
│  │  • urbanmove.user.requests       (6 partitions)          │   │
│  │  • urbanmove.alerts.output       (6 partitions)          │   │
│  │                                                          │   │
│  │  3 brokers × 3 AZs  |  Replication factor: 3            │   │
│  │  Retention: 7 days   |  TLS + SASL/SCRAM auth            │   │
│  │  Confluent Schema Registry (Avro schema enforcement)     │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

**Key tools:**
- `AWS IoT Core` — managed MQTT for vehicle/sensor ingestion
- `Apache Kafka on EKS (Strimzi)` — open-source, partitioned, durable event streaming backbone; replaces Kinesis Data Streams
- `Confluent Schema Registry` — Avro schema enforcement on all Kafka topics (data quality gate)
- `Amazon API Gateway` — HTTP/WebSocket entry for mobile apps
- `AWS WAF` — protect against injection, DDoS at the edge

**Why Kafka over Kinesis here:**
- No shard-limit math — partitions scale linearly with load
- 7-day (configurable forever) retention vs Kinesis 24h default
- Vendor-neutral: same API works locally, on EKS, and on MSK
- Native Flink Kafka source connector — zero friction
- Kafka Connect ecosystem for S3, JDBC, and external sinks

---

### LAYER 2 — Stream Processing Pipeline (Real-Time)

> **All three components — Kafka, Apache Flink, and Kafka Connect — run inside EKS as native Kubernetes workloads.**

```
┌─────────────────────────────────────────────────────────────────┐
│          STREAM PROCESSING PIPELINE  (fully on EKS)            │
│                                                                 │
│  Apache Kafka (Strimzi on EKS)                                  │
│         │                                                       │
│         ├──────────────────────────────────────────┐           │
│         │                                          │           │
│         ▼                                          ▼           │
│  ┌────────────────────────┐        ┌─────────────────────────┐ │
│  │   Apache Flink          │        │   AWS Lambda            │ │
│  │  (Flink K8s Operator   │        │   (lightweight events)  │ │
│  │   on EKS)              │        │   - alert triggers      │ │
│  │                        │        │   - Slack / SNS notify  │ │
│  │  Kafka source connector│        └──────────┬──────────────┘ │
│  │  → consumes topics     │                   │               │
│  │                        │                   │               │
│  │  Jobs (TaskManager     │                   │               │
│  │  pods, auto-scaling):  │                   │               │
│  │  • Congestion score    │                   │               │
│  │  • ETA calculation     │                   │               │
│  │  • Anomaly detect      │                   │               │
│  │  • Geo-aggregation     │                   │               │
│  │  • Route scoring       │                   │               │
│  │                        │                   │               │
│  │  Output → Kafka topic  │                   │               │
│  │  urbanmove.alerts.*    │                   │               │
│  └──────────┬─────────────┘                   │               │
│             │                                 │               │
│             └───────────────┬─────────────────┘               │
│                             │                                  │
│                             ▼                                  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │          Kafka Connect  (Strimzi KafkaConnect CRD)       │  │
│  │          Distributed mode — runs as EKS pods             │  │
│  │                                                          │  │
│  │  Connectors:                                             │  │
│  │  • S3 Sink Connector  → s3://urbanmove-raw/  (Parquet)   │  │
│  │  • JDBC Sink Connector → Aurora PostgreSQL (trip events) │  │
│  │  • DynamoDB Sink      → live vehicle state               │  │
│  │  • Elasticsearch Sink → OpenSearch (log/search index)   │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

**EKS Deployment breakdown:**

| Component | Kubernetes Resource | Operator |
|---|---|---|
| Kafka Brokers | `Kafka` CRD (StatefulSet) | Strimzi Operator |
| Kafka Connect | `KafkaConnect` CRD (Deployment) | Strimzi Operator |
| Schema Registry | Deployment + Service | Helm chart |
| Flink JobManager | Deployment (1 pod, HA via ZooKeeper) | Flink K8s Operator |
| Flink TaskManagers | Deployment (auto-scale 2–10 pods) | Flink K8s Operator |
| KEDA Scaler | `ScaledObject` on Kafka consumer lag | KEDA |

**Key tools:**
- `Apache Kafka (Strimzi Operator)` — self-managed Kafka cluster on EKS; topics, users, ACLs all via K8s CRDs
- `Apache Flink (Flink Kubernetes Operator)` — stateful stream processing with native Kafka source/sink connector
- `Kafka Connect (Strimzi)` — replaces Kinesis Data Firehose; routes processed events to S3, Aurora, DynamoDB, OpenSearch
- `KEDA` — scales Flink TaskManager pods based on Kafka consumer group lag
- `AWS Lambda` — lightweight event-driven triggers for alerting

**Flink Jobs:**
| Job | Window | Input Topic | Output |
|---|---|---|---|
| Congestion Detector | 2-min tumbling | vehicle.telemetry | urbanmove.alerts.congestion → DynamoDB |
| ETA Estimator | 30s sliding | vehicle.telemetry | urbanmove.eta.updates → ElastiCache |
| Anomaly Detector | 5-min session | vehicle.telemetry | urbanmove.alerts.anomaly → SNS |
| Fleet Aggregator | 1-min hopping | vehicle.telemetry | urbanmove.fleet.heatmap → DynamoDB |
| Route Scorer | event-driven | user.requests | urbanmove.routing.results → ElastiCache |

---

### LAYER 3 — Batch Processing Pipeline (Analytics)

```
┌─────────────────────────────────────────────────────────────────┐
│               BATCH PROCESSING PIPELINE                         │
│                                                                 │
│  S3 Data Lake (raw Parquet)                                     │
│         │                                                       │
│         ▼                                                       │
│  ┌─────────────────────────────────────────────────────┐       │
│  │              AWS Glue (ETL)                         │       │
│  │  - Crawlers auto-discover schema                    │       │
│  │  - PySpark jobs for daily aggregations              │       │
│  │  - Data quality checks (Glue DQ)                   │       │
│  └──────────────────────┬──────────────────────────────┘       │
│                         │                                       │
│         ┌───────────────┼─────────────────┐                    │
│         ▼               ▼                 ▼                    │
│  ┌────────────┐  ┌────────────┐  ┌─────────────────┐          │
│  │  Amazon    │  │  Amazon    │  │  Amazon         │          │
│  │  Redshift  │  │  Athena    │  │  SageMaker      │          │
│  │ (warehouse)│  │ (ad-hoc SQL│  │ (ML training)   │          │
│  │            │  │  on S3)    │  │                 │          │
│  │ Daily KPIs │  │ Report gen │  │ • Route demand  │          │
│  │ Trend rpts │  │ Compliance │  │   forecasting   │          │
│  └────────────┘  └────────────┘  │ • Congestion    │          │
│                                  │   prediction    │          │
│                                  │ • Anomaly model │          │
│                                  └─────────────────┘          │
└─────────────────────────────────────────────────────────────────┘
```

**Orchestration:** Apache Airflow on `Amazon MWAA` schedules all batch jobs with DAGs.

---

### LAYER 4 — Storage Layer

```
┌─────────────────────────────────────────────────────────────────┐
│                      STORAGE LAYER                              │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                  S3 Data Lake (3-zone)                  │   │
│  │  s3://urbanmove-raw/      — raw events (Parquet/JSON)   │   │
│  │  s3://urbanmove-curated/  — processed, schema-enforced  │   │
│  │  s3://urbanmove-archive/  — Glacier after 90 days       │   │
│  │  Encryption: SSE-KMS  |  Versioning: ON  |  MFA delete  │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌──────────────────┐  ┌──────────────────┐  ┌─────────────┐  │
│  │  Amazon DynamoDB │  │  Amazon RDS       │  │  Amazon     │  │
│  │  (operational)   │  │  PostgreSQL       │  │  ElastiCache│  │
│  │                  │  │  (Aurora)         │  │  Redis      │  │
│  │  • vehicle state │  │                  │  │             │  │
│  │  • live positions│  │  • user accounts  │  │  • routing  │  │
│  │  • session data  │  │  • trip history   │  │    cache    │  │
│  │  • route cache   │  │  • audit logs     │  │  • session  │  │
│  │  TTL: 10 min     │  │  Multi-AZ standby │  │    tokens   │  │
│  │  Global tables   │  │  Read replicas    │  │  • rate lim │  │
│  └──────────────────┘  └──────────────────┘  └─────────────┘  │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │          Amazon Redshift Serverless (Analytics DW)       │  │
│  │  • historical KPIs, route performance, fleet analytics   │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

**Storage decision matrix:**
| Data Type | Store | Justification |
|---|---|---|
| Raw telemetry events | S3 | Cheap, durable, Athena-queryable |
| Live vehicle positions | DynamoDB | <10ms reads, TTL auto-expire |
| User accounts, trips | Aurora PostgreSQL | ACID, relational, Multi-AZ |
| Route/traffic cache | ElastiCache Redis | Sub-millisecond, pub/sub |
| Historical analytics | Redshift Serverless | SQL warehouse, pay-per-query |
| ML model artifacts | S3 + SageMaker registry | Versioned, reproducible |

---

### LAYER 5 — Application / Microservices Layer

```
┌─────────────────────────────────────────────────────────────────┐
│            MICROSERVICES LAYER (EKS — Kubernetes)               │
│                                                                 │
│  Namespace: urbanmove-prod                                      │
│                                                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────────┐ │
│  │  User Svc   │  │  Routing    │  │  Fleet Management Svc   │ │
│  │  FastAPI    │  │  Engine Svc │  │  FastAPI                │ │
│  │  2 replicas │  │  FastAPI    │  │  2 replicas             │ │
│  │             │  │  3 replicas │  │                         │ │
│  │  • register │  │             │  │  • vehicle CRUD         │ │
│  │  • login    │  │  • A* algo  │  │  • live tracking        │ │
│  │  • profile  │  │  • ML route │  │  • dispatch             │ │
│  └─────────────┘  └─────────────┘  └─────────────────────────┘ │
│                                                                 │
│  ┌─────────────────────┐  ┌────────────────────────────────┐   │
│  │  Analytics API Svc  │  │   Notification Svc             │   │
│  │  FastAPI            │  │   (Amazon SNS + SES)           │   │
│  │  2 replicas         │  │                                │   │
│  │                     │  │  • push alerts                 │   │
│  │  • dashboard data   │  │  • SMS for incidents           │   │
│  │  • KPI endpoints    │  │  • email reports               │   │
│  │  • Athena queries   │  │                                │   │
│  └─────────────────────┘  └────────────────────────────────┘   │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              Operator Dashboard (React)                  │  │
│  │              Deployed on AWS Amplify / CloudFront        │  │
│  │              + Grafana embedded iframes                  │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

**Service mesh:** `AWS App Mesh` (Envoy sidecar) for mTLS between services, circuit breaking, retries.

---

### LAYER 6 — API Gateway & Networking

```
Internet
    │
    ▼
┌───────────────────────────────────────────────────────────────┐
│                    PUBLIC ZONE                                │
│                                                               │
│  Route 53 (DNS + health checks + failover routing)           │
│      │                                                        │
│  CloudFront CDN (static assets, React dashboard)             │
│      │                                                        │
│  AWS WAF v2 (OWASP rules, rate limiting, geo-blocking)       │
│      │                                                        │
│  Application Load Balancer (ALB)                             │
│  ┌───┴────────────────────────────────────────────────────┐  │
│  │          VPC (us-east-1)  — 3 AZs                      │  │
│  │                                                        │  │
│  │  Public Subnets (AZ-a, AZ-b, AZ-c)                    │  │
│  │    NAT Gateways, ALB nodes, Bastion Host               │  │
│  │                                                        │  │
│  │  Private Subnets — App Tier                            │  │
│  │    EKS Node Groups (c6i.xlarge, auto-scaling)          │  │
│  │    Flink workers                                       │  │
│  │                                                        │  │
│  │  Private Subnets — Data Tier                           │  │
│  │    Aurora PostgreSQL, ElastiCache, DynamoDB VPC EP     │  │
│  │    Redshift                                            │  │
│  │                                                        │  │
│  │  VPC Endpoints (S3, DynamoDB, SSM, ECR, CloudWatch)    │  │
│  │  No traffic leaves AWS backbone                        │  │
│  └────────────────────────────────────────────────────────┘  │
└───────────────────────────────────────────────────────────────┘
```

---

### LAYER 6b — EKS Data Streaming Stack (Kafka + Flink + Kafka Connect)

> All three open-source components co-exist inside the same EKS cluster under a dedicated `streaming` namespace, managed by Kubernetes operators. This eliminates the need for any managed streaming AWS services.

```
┌─────────────────────────────────────────────────────────────────┐
│              EKS CLUSTER  —  streaming namespace                │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Strimzi Operator (watches Kafka CRDs)                   │  │
│  │                                                          │  │
│  │  ┌─────────────────────────────────────────────────┐    │  │
│  │  │  Kafka Cluster  (KafkaNodePool CRD)             │    │  │
│  │  │  broker-0 (AZ-a)  broker-1 (AZ-b)  broker-2    │    │  │
│  │  │  Storage: gp3 EBS 500GB per broker              │    │  │
│  │  │  ZooKeeper: 3-node ensemble (or KRaft mode)     │    │  │
│  │  └─────────────────────────────────────────────────┘    │  │
│  │                                                          │  │
│  │  ┌─────────────────────────────────────────────────┐    │  │
│  │  │  Kafka Connect Cluster  (KafkaConnect CRD)      │    │  │
│  │  │  3 worker pods (distributed mode)               │    │  │
│  │  │  Connectors managed via REST API or CRDs:       │    │  │
│  │  │   - S3SinkConnector   (→ s3://urbanmove-raw)    │    │  │
│  │  │   - JdbcSinkConnector (→ Aurora PostgreSQL)     │    │  │
│  │  │   - DynamoDBSink      (→ vehicle state table)   │    │  │
│  │  │   - OpenSearchSink    (→ log/search index)      │    │  │
│  │  └─────────────────────────────────────────────────┘    │  │
│  │                                                          │  │
│  │  ┌─────────────────────────────────────────────────┐    │  │
│  │  │  Schema Registry  (Confluent OSS Helm chart)    │    │  │
│  │  │  Avro schema validation on produce/consume      │    │  │
│  │  └─────────────────────────────────────────────────┘    │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Flink Kubernetes Operator (watches FlinkDeployment CRD) │  │
│  │                                                          │  │
│  │  ┌─────────────────────────────────────────────────┐    │  │
│  │  │  Flink Application Cluster                      │    │  │
│  │  │  JobManager:    1 pod  (HA via ConfigMap leader) │    │  │
│  │  │  TaskManagers:  2–10 pods (KEDA auto-scale)     │    │  │
│  │  │  Checkpoints:   s3://urbanmove-flink-ckpt/      │    │  │
│  │  │  Savepoints:    s3://urbanmove-flink-save/      │    │  │
│  │  │                                                 │    │  │
│  │  │  Kafka Source  →  Flink Jobs  →  Kafka Sink     │    │  │
│  │  └─────────────────────────────────────────────────┘    │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  KEDA (Kubernetes Event-Driven Autoscaler)               │  │
│  │  ScaledObject: watches Kafka consumer group lag          │  │
│  │  Lag > 10,000 msgs → scale Flink TaskManagers up        │  │
│  │  Lag < 1,000 msgs  → scale down (min 2 pods)            │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

**Helm Charts & Operators used:**
| Tool | Helm Chart / Operator | Version |
|---|---|---|
| Strimzi (Kafka + Connect) | `strimzi/strimzi-kafka-operator` | 0.40+ |
| Flink K8s Operator | `flink-kubernetes-operator` | 1.8+ |
| Schema Registry | `confluentinc/cp-schema-registry` | 7.6+ |
| KEDA | `kedacore/keda` | 2.13+ |

**Cross-component data flow:**
```
IoT Core / API Gateway
        │
        ▼
   Kafka Broker (Strimzi)
        │
        ├──► Flink TaskManagers (consume via KafkaSource)
        │          │
        │          └──► Kafka Sink → urbanmove.alerts.* topic
        │                                    │
        └──► Kafka Connect workers           │
                   │                        ▼
                   ├──► S3 (raw Parquet)   Lambda → SNS → Slack
                   ├──► Aurora PostgreSQL
                   └──► DynamoDB (live state)
```

---

### LAYER 7 — Security Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    SECURITY LAYERS                              │
│                                                                 │
│  IDENTITY & ACCESS                                              │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Amazon Cognito User Pool                                │  │
│  │  • JWT tokens (15 min access / 30 day refresh)           │  │
│  │  • MFA for operators                                     │  │
│  │  • OAuth2 / OpenID Connect                               │  │
│  │  AWS IAM Roles (least privilege, per microservice)       │  │
│  │  IAM Identity Center for dev team SSO                   │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  DATA PROTECTION                                               │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  AWS KMS CMKs — per data classification (raw/curated)    │  │
│  │  S3 SSE-KMS encryption at rest                          │  │
│  │  Aurora encryption at rest + TLS in transit             │  │
│  │  ElastiCache in-transit encryption (TLS)                │  │
│  │  Kafka TLS in-transit + SASL/SCRAM authentication      │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  NETWORK SECURITY                                              │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Security Groups (stateful, deny-by-default)             │  │
│  │  NACLs on subnet boundaries                              │  │
│  │  AWS WAF: SQLi, XSS, rate limiting (1000 req/min/IP)    │  │
│  │  AWS Shield Standard (DDoS)                             │  │
│  │  VPC Flow Logs → CloudWatch → alerts                    │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  SECRETS & COMPLIANCE                                          │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  AWS Secrets Manager (DB creds, API keys, rotation 30d) │  │
│  │  AWS Config rules (compliance drift detection)          │  │
│  │  AWS CloudTrail (all API calls, S3 object-level)        │  │
│  │  Amazon GuardDuty (threat intelligence, anomaly)        │  │
│  │  Amazon Inspector (container vuln scanning)             │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

---

### LAYER 8 — ML / Intelligence Layer

```
┌─────────────────────────────────────────────────────────────────┐
│                     ML / AI LAYER                               │
│                                                                 │
│  Training Pipeline (SageMaker Pipelines)                        │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  S3 curated data → SageMaker Feature Store              │  │
│  │       → Training Jobs (ml.m5.4xlarge spot instances)    │  │
│  │       → Model Registry (versioned, approved)            │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
│  Models:                                                        │
│  ┌─────────────────────┬──────────────────────────────────┐    │
│  │ Model               │ Algorithm / Framework             │    │
│  ├─────────────────────┼──────────────────────────────────┤    │
│  │ Demand Forecasting  │ Prophet (time-series)             │    │
│  │ Congestion Predict  │ XGBoost (tabular features)        │    │
│  │ Route Recommend     │ Graph Neural Net (DGL + PyTorch)  │    │
│  │ Anomaly Detection   │ Isolation Forest (unsupervised)   │    │
│  └─────────────────────┴──────────────────────────────────┘    │
│                                                                 │
│  Inference:                                                     │
│  SageMaker Real-Time Endpoints (auto-scaling, A/B shadow)       │
│  Results pushed to ElastiCache for Routing Engine to consume    │
└─────────────────────────────────────────────────────────────────┘
```

---

### LAYER 9 — Observability Stack

```
┌─────────────────────────────────────────────────────────────────┐
│                   OBSERVABILITY STACK                           │
│                                                                 │
│  METRICS                                                        │
│  CloudWatch Container Insights → EKS pod/node metrics           │
│  Amazon Managed Prometheus (AMP) ← Prometheus scrape           │
│  Amazon Managed Grafana (AMG) → dashboards                      │
│                                                                 │
│  Dashboards:                                                    │
│  • Fleet Live Map (WebSocket + Mapbox GL)                       │
│  • Congestion Heatmap (Grafana Geomap)                          │
│  • Kafka consumer lag, Flink checkpoint latency, ETA accuracy  │
│  • Infrastructure cost by service (CloudWatch Billing)         │
│                                                                 │
│  LOGS                                                           │
│  Fluent Bit (DaemonSet on EKS) → CloudWatch Logs              │
│  OpenSearch Service (log aggregation + full-text search)       │
│  Log Insights queries for operational debugging                │
│                                                                 │
│  TRACES                                                         │
│  AWS X-Ray (distributed tracing across microservices)          │
│  X-Ray SDK in each FastAPI service                             │
│  Service Map → identify latency hotspots                       │
│                                                                 │
│  ALERTS                                                         │
│  CloudWatch Alarms → SNS → PagerDuty / Slack webhook           │
│  SLO: 99.9% uptime, <200ms p99 API latency, <5s stream lag    │
└─────────────────────────────────────────────────────────────────┘
```

---

### LAYER 10 — CI/CD Pipeline

```
Developer Push
     │
     ▼
GitHub (main branch protected, PR reviews required)
     │
     ▼
GitHub Actions
  ├── Unit tests (pytest)
  ├── Security scan (Bandit, Trivy image scan)
  ├── Build Docker images → ECR
  └── Terraform plan (infra diff preview)
     │
     ▼ (on merge to main)
AWS CodePipeline
  ├── CodeBuild: Docker build + push to ECR
  ├── Terraform Apply (infra changes)
  └── EKS Deploy via Helm charts
        ├── Staging namespace → smoke tests
        └── Production namespace (blue/green via ALB weighted routing)
     │
     ▼
Argo CD (GitOps — reconciles desired vs actual cluster state)
```

**IaC:** All infrastructure defined in `Terraform` modules. State in S3 + DynamoDB lock table.

---

### LAYER 11 — Disaster Recovery

```
┌─────────────────────────────────────────────────────────────────┐
│                  DISASTER RECOVERY                              │
│                                                                 │
│  RTO: 30 minutes  |  RPO: 5 minutes                            │
│                                                                 │
│  Strategy: Warm Standby in us-west-2                           │
│                                                                 │
│  Primary (us-east-1)          Standby (us-west-2)              │
│  ────────────────────         ──────────────────               │
│  Aurora Multi-AZ       →CRR→  Aurora Global DB replica         │
│  S3 buckets            →CRR→  S3 Cross-Region Replication      │
│  DynamoDB Global Tables        Active-active replica            │
│  ECR images            →rep→  ECR mirrored                     │
│  EKS (active, 3 AZ)           EKS (scaled-down, warm)         │
│                                                                 │
│  Failover:                                                      │
│  Route 53 health check → auto DNS failover if primary down     │
│  Aurora Global DB promote standby (<1 min RTO for DB)          │
│  Kafka: MirrorMaker 2 (on EKS) replicates topics cross-region  │
│                                                                 │
│  Backup Schedule:                                               │
│  • Aurora: automated snapshots every 5 min, 35-day retention   │
│  • S3: versioning + Object Lock (WORM for compliance)          │
│  • DynamoDB: PITR (Point-in-Time Recovery) enabled             │
│  • EKS configs: Velero daily backup → S3                       │
└─────────────────────────────────────────────────────────────────┘
```

---

## Complete Technology Stack Summary

| Layer | AWS Service | Open Source |
|---|---|---|
| Data Ingestion | IoT Core, API Gateway | Apache Kafka (Strimzi on EKS), Mosquitto MQTT (sim) |
| Stream Processing | Lambda | Apache Flink (Flink K8s Operator on EKS), Kafka Connect (Strimzi) |
| Batch Processing | Glue, MWAA, Athena | Apache Spark, Apache Airflow |
| ML/AI | SageMaker Pipelines, Endpoints | PyTorch, XGBoost, Prophet, DGL |
| Storage - Hot | DynamoDB, ElastiCache Redis | Redis OSS |
| Storage - Warm | Aurora PostgreSQL, Redshift Serverless | PostgreSQL |
| Storage - Cold | S3 + Glacier | Apache Parquet, Delta Lake format |
| Compute | EKS (Kubernetes) | Docker, Helm, Argo CD |
| API | API Gateway, ALB | FastAPI, Uvicorn |
| Frontend | CloudFront, Amplify | React, Mapbox GL JS, Grafana |
| Security | Cognito, WAF, GuardDuty, KMS, Secrets Manager, Inspector | OWASP, cert-manager |
| Observability | CloudWatch, AMP, AMG, X-Ray, OpenSearch | Prometheus, Grafana, Fluent Bit |
| Networking | VPC, Route 53, Shield, App Mesh | Envoy |
| CI/CD | CodePipeline, ECR | GitHub Actions, Terraform, Helm |
| DR | Aurora Global, S3 CRR, Route 53 failover | Velero |

---

## Scalability Design

- **Horizontal:** EKS HPA (CPU >60% → scale pods), KEDA `ScaledObject` watches Kafka consumer group lag → scales Flink TaskManager pods from 2 to 20 automatically
- **Kafka:** Add partitions per topic to scale throughput; Strimzi handles rebalancing with no downtime
- **Flink:** Flink Kubernetes Operator adjusts parallelism dynamically; checkpoints stored in S3 for fault tolerance
- **Kafka Connect:** Distributed mode — add Connect worker pods via HPA when connector task lag grows
- **Vertical:** Aurora auto-scaling read replicas during peak hours
- **Database:** DynamoDB on-demand mode, Redshift Serverless auto-pauses during off-hours
- **Cost:** Spot instances for Flink TaskManagers and SageMaker training (60-80% savings), S3 Intelligent-Tiering, reserved EC2 for Kafka brokers and baseline EKS nodes

---

## Evaluation Criterion Alignment

| Criterion (weight) | How this design addresses it |
|---|---|
| Architecture Quality (25%) | 11-layer design, clear separation of concerns, multi-AZ HA, data flow documented |
| Implementation (25%) | Containerized EKS + Helm, Terraform IaC, GitHub Actions CI/CD, Flink jobs, FastAPI services |
| Security & Cloud (15%) | Cognito, WAF, KMS, GuardDuty, mTLS, VPC isolation, least-privilege IAM |
| Technical Report (20%) | Each layer maps directly to report sections (architecture, security, cost, DR) |
| Presentation (15%) | Live Grafana dashboard, Mapbox fleet map, SageMaker prediction demo |

---

## Recommended Build Order (Prototype Sequence)

```
Week 1: IaC foundation
  └─ Terraform: VPC, subnets, EKS cluster, ECR, S3 buckets, Cognito

Week 2: Data pipeline
  └─ IoT simulator → Kafka (Strimzi on EKS) → Flink job (congestion) → Kafka Connect → DynamoDB + S3

Week 3: Services
  └─ FastAPI microservices (user, routing, fleet) → EKS → ALB

Week 4: Analytics + ML
  └─ Glue crawler → Athena → Redshift → SageMaker demand forecast

Week 5: Observability + Security
  └─ Prometheus/Grafana → X-Ray → WAF → GuardDuty → CloudTrail

Week 6: DR + CI/CD
  └─ S3 CRR, Aurora Global, Velero, GitHub Actions → CodePipeline
```

This design delivers a complete, production-grade, AWS + open-source platform. The fully EKS-integrated streaming stack (Kafka via Strimzi + Apache Flink via Flink K8s Operator + Kafka Connect via Strimzi) eliminates proprietary lock-in, reduces cost compared to managed equivalents, and gives full operational control — all within the same Kubernetes cluster running your application microservices.