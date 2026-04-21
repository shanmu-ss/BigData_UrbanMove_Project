# Architecture Overview

> [← README](../README.md) | [Infrastructure →](02-infrastructure.md)

---

## Table of Contents

- [System Purpose](#system-purpose)
- [Design Principles](#design-principles)
- [Full Architecture Diagram](#full-architecture-diagram)
- [Application Layers](#application-layers)
- [Traffic Flow](#traffic-flow)
- [Service Communication Map](#service-communication-map)
- [Deployment Phases](#deployment-phases)
- [Technology Rationale](#technology-rationale)

---

## System Purpose

UrbanMove is a **real-time smart mobility platform** designed to demonstrate a production-grade cloud-native streaming data pipeline. It:

- Simulates a 50-vehicle urban fleet generating continuous GPS and telemetry data
- Ingests, stores and distributes all telemetry via Apache Kafka
- Detects anomalies (speeding, overheating, battery failures) in real time
- Sinks historical data permanently to PostgreSQL via Kafka Connect
- Caches live vehicle positions in Redis for sub-millisecond API reads
- Exposes a REST API for fleet management, congestion analysis and routing

---

## Design Principles

| Principle | Implementation |
|---|---|
| **Event-driven** | All services communicate via Kafka topics — no direct service-to-service calls |
| **Stateless services** | ECS Fargate tasks are ephemeral; all state lives in RDS, Redis or S3 |
| **Infrastructure as Code** | 100% Terraform — reproducible from scratch with `terraform apply` |
| **Defence in depth** | Private subnets, security groups, Secrets Manager, no public RDS/Redis |
| **Cost-aware** | Self-hosted Kafka on ECS (free-tier) instead of managed MSK ($300+/month) |
| **Observable** | Every service logs to CloudWatch; 18 metric alarms; SNS notifications |

---

## Full Architecture Diagram

```
                              INTERNET
                                  │
                         ┌────────▼────────┐
                         │  Route 53 / DNS │
                         │   (optional)    │
                         └────────┬────────┘
                                  │
                    ┌─────────────▼──────────────┐
                    │  Application Load Balancer  │
                    │  (internet-facing, port 80) │
                    │  10.0.1.0/24, 10.0.2.0/24  │
                    └────────────┬───────────────┘
                                 │ port 8000
              ┌──────────────────┴──────────────────┐
              │         PRIVATE SUBNETS              │
              │      10.0.10.0/24 · 10.0.20.0/24    │
              │                                      │
              │   ┌───────────┐  ┌───────────┐      │
              │   │  API #1   │  │  API #2   │      │
              │   │ FastAPI   │  │ FastAPI   │      │
              │   │ :8000     │  │ :8000     │      │
              │   └─────┬─────┘  └─────┬────┘      │
              │         └──────┬────────┘           │
              │                │                    │
              │    ┌───────────┼───────────┐        │
              │    ▼                       ▼        │
              │ ┌──────────┐         ┌──────────┐  │
              │ │  Redis   │         │PostgreSQL│  │
              │ │ (cache)  │         │  (RDS)   │  │
              │ │  :6379   │         │  :5432   │  │
              │ └──────────┘         └────┬─────┘  │
              │                          ▲         │
              │          ┌───────────────┤         │
              │          │               │         │
              │   ┌──────┴──────┐ ┌──────┴──────┐  │
              │   │  alerts-    │ │   kafka-    │  │
              │   │  processor  │ │   connect   │  │
              │   │ (consumer)  │ │ (JDBC sink) │  │
              │   └──────┬──────┘ └──────┬──────┘  │
              │          │               │         │
              │          └───────┬────────┘         │
              │                  │ consume           │
              │         ┌────────▼────────┐         │
              │         │  Apache Kafka   │         │
              │         │  3.7.1 KRaft    │         │
              │         │  :9092          │         │
              │         └────────┬────────┘         │
              │                  │ produce           │
              │         ┌────────▼────────┐         │
              │         │   Simulator     │         │
              │         │  (50 vehicles)  │         │
              │         └─────────────────┘         │
              │                                      │
              │   ┌─────────────────────────────┐   │
              │   │  Flink JobManager           │   │
              │   │  Flink TaskManager          │   │
              │   │  (stream aggregations)      │   │
              │   └──────────────┬──────────────┘   │
              └──────────────────┼──────────────────┘
                                 │
                    ┌────────────▼───────────┐
                    │   S3 Buckets           │
                    │   - Flink checkpoints  │
                    │   - Kafka logs         │
                    └────────────────────────┘

          ┌───────────────────────────────────────┐
          │  AWS MANAGED SERVICES                 │
          │  CloudWatch · Secrets Manager         │
          │  ECR · IAM · SNS · Route53            │
          └───────────────────────────────────────┘
```

---

## Application Layers

### Layer 0 — Cloud Infrastructure

Managed entirely by Terraform. Contains:
- **VPC** (10.0.0.0/16): the network boundary for all resources
- **Subnets**: 2 public (ALB/NAT) + 2 private (all services) across 2 AZs
- **NAT Gateway**: enables private subnet outbound traffic (ECR pulls, CloudWatch)
- **Security Groups**: firewall rules enforcing least-privilege between tiers
- **IAM**: execution and task roles scoped to minimum required permissions
- **ECR**: container image registry with lifecycle policies

### Layer 1 — Data Ingestion

**Vehicle Simulator** (`simulator/vehicle_simulator.py`):
- Maintains state for 50 vehicles
- Every 100ms emits a telemetry JSON for each vehicle
- Telemetry: `vehicle_id`, `latitude`, `longitude`, `speed_kmh`, `battery_level`, `engine_temp_c`, `road_segment_id`, `status`, `timestamp`
- Wraps messages in Kafka Connect schema envelope for JDBC sink compatibility
- Publishes to two topics: `urbanmove.vehicle.telemetry` + `urbanmove.traffic.events`

### Layer 2 — Message Bus

**Apache Kafka 3.7.1** (KRaft mode, self-hosted on ECS):
- **No ZooKeeper** — KRaft (Kafka Raft) handles metadata natively (introduced Kafka 3.3)
- Single broker, 3 partitions per topic, replication factor 1
- Topics:

| Topic | Partitions | Producer | Consumers |
|---|---|---|---|
| `urbanmove.vehicle.telemetry` | 3 | Simulator | alerts-processor, Kafka Connect, Flink |
| `urbanmove.alerts` | 3 | alerts-processor | Kafka Connect (sink) |
| `urbanmove.congestion` | 3 | Flink | Kafka Connect (sink) |
| `urbanmove.traffic.events` | 3 | Simulator | Flink |
| `_connect-configs` | 1 | Kafka Connect | Kafka Connect |
| `_connect-offsets` | 25 | Kafka Connect | Kafka Connect |
| `_connect-status` | 5 | Kafka Connect | Kafka Connect |

**ECS Service Connect** provides the stable DNS alias `kafka:9092` used by all other services. When the Kafka task restarts (new IP), the Service Connect proxy automatically updates routing — no DNS TTL propagation delays.

### Layer 3 — Stream Processing

Two parallel stream processors:

**alerts-processor** (Python, kafka-python):
- Consumer group: `urbanmove-alerts-processor`
- Per-message rules engine — O(1) per message
- Writes to Redis: `r.setex(f"fleet:live:{vehicle_id}", 300, json.dumps(payload))`
- Writes to PostgreSQL: inserts alert rows
- Produces alerts to `urbanmove.alerts` topic

**Apache Flink 1.18** (JobManager + TaskManager on ECS):
- Reads `urbanmove.traffic.events`
- Performs windowed aggregations (segment-level congestion scoring)
- Outputs to `urbanmove.congestion` topic
- Checkpoints state to S3 every 60 seconds for fault tolerance

### Layer 4 — Storage

**PostgreSQL 15 (RDS)**:
- `vehicle_events`: raw telemetry (every message from Kafka Connect sink)
- `alerts`: anomaly events from alerts-processor
- `vehicles`: 50 seeded vehicle records
- `congestion_snapshots`: windowed aggregations from Flink
- `route_recommendations`: cached routing decisions

**Amazon S3**:
- `urbanmove-prod-flink-{account}`: Flink job checkpoints
- `urbanmove-prod-kafka-logs-{account}`: Kafka log archival

### Layer 5 — Cache

**Redis 7 (ElastiCache)**:
- Key pattern: `fleet:live:{vehicle_id}` → latest JSON payload
- TTL: 300 seconds (5 minutes) — if a vehicle stops transmitting, its entry expires
- Policy: `allkeys-lru` — evicts least-recently-used keys when memory pressure occurs
- Max memory: 256 MB (sufficient for 50 vehicles × ~2KB each = ~100KB active set)
- No auth token — access controlled purely by VPC security group

### Layer 6 — Presentation

**FastAPI** (2 replicas behind ALB):
- Stateless — reads from PostgreSQL and Redis on each request
- On startup: executes `init_db.sql` with retry logic (10 attempts, 5s apart)
- Health check at `/health` verifies both PostgreSQL and Redis connectivity
- ALB distributes requests between the two replicas using round-robin

**Kafka Connect** (distributed mode):
- Runs 3 JDBC Sink connectors: vehicle-events, alerts, congestion
- Schema-aware — uses the envelope schema produced by the simulator
- Writes to PostgreSQL tables without any application code

---

## Traffic Flow

### External Read Request (e.g. `/fleet/live`)

```
Client
  │ HTTP GET /fleet/live
  ▼
ALB (port 80)
  │ routes to healthy target (port 8000)
  ▼
FastAPI container (either replica)
  │ KEYS fleet:live:* + MGET
  ▼
Redis (ElastiCache, private subnet)
  │ returns 50 JSON payloads
  ▼
FastAPI serializes → HTTP 200 JSON
  │
  ▼
Client receives response
```

Average latency: **< 5ms** (Redis in-memory read within same VPC)

### Telemetry Write Path (vehicle event)

```
Simulator (ECS task)
  │ confluent_kafka.Producer.produce()
  │ topic: urbanmove.vehicle.telemetry
  ▼
Kafka Broker (ECS, :9092, Service Connect DNS: kafka)
  │
  ├──▶ Consumer Group: urbanmove-alerts-processor
  │      alerts-processor (ECS task)
  │        │ rule evaluation
  │        ├──▶ Redis SETEX fleet:live:{id} (live cache update)
  │        ├──▶ PostgreSQL INSERT INTO alerts (if anomaly)
  │        └──▶ Kafka PRODUCE urbanmove.alerts (if anomaly)
  │
  └──▶ Kafka Connect (ECS task)
         JDBC Sink Connector
           │
           └──▶ PostgreSQL INSERT INTO vehicle_events (every message)
```

Throughput: ~10 events/second × 50 vehicles = ~500 messages/second

### Alert Escalation Path

```
alerts-processor → urbanmove.alerts topic
                          │
                          ▼
                  Kafka Connect JDBC sink
                          │
                          ▼
                  PostgreSQL alerts table
                          │
                          ▼
                  FastAPI /alerts/recent
                          │
                          ▼
                  Client / operator dashboard
```

---

## Service Communication Map

```
                    ┌─────────────┐
                    │  Simulator  │──────────────────────────────────┐
                    └─────────────┘                                  │
                           │ produce                                 │ produce
                           │ urbanmove.vehicle.telemetry             │ urbanmove.traffic.events
                           ▼                                         ▼
                    ┌─────────────────────────────────────────────────────┐
                    │                Apache Kafka :9092                   │
                    └──────────────────────┬──────────────────────────────┘
                                           │
               ┌───────────────────────────┼──────────────────────────────┐
               │                           │                              │
               ▼                           ▼                              ▼
        ┌──────────────┐          ┌────────────────┐             ┌──────────────┐
        │alerts-process│          │  Kafka Connect │             │   Flink      │
        │  consumer    │          │  JDBC Sink     │             │  JM + TM     │
        └──────┬───────┘          └───────┬────────┘             └──────┬───────┘
               │                          │                             │
         ┌─────┴───────┐                  │                             │
         ▼             ▼                  ▼                             ▼
      Redis         Kafka             PostgreSQL                    Kafka
   fleet:live    urbanmove              vehicle_events        urbanmove.congestion
    {vehicle}      .alerts                alerts                        │
         ▲                                   ▲                          │
         │                                   │                          ▼
         │                                   │                    PostgreSQL
         └───────────────────────────────────┴─               congestion_snapshots
                                             │
                                             ▼
                                      ┌────────────┐
                                      │  FastAPI   │
                                      │  ×2 tasks  │
                                      └────────────┘
                                             │
                                             ▼
                                          Client
```

**Rules:**
- No service calls Kafka directly except Simulator (producer), alerts-processor (consumer+producer), and Kafka Connect (consumer)
- Flink reads `urbanmove.traffic.events` and writes to `urbanmove.congestion`
- FastAPI only reads — it never writes to Kafka or modifies PostgreSQL schema
- All services get secrets (DB password) from AWS Secrets Manager at startup

---

## Deployment Phases

### Phase 1 — Local Docker Compose ($0/month)

All 11 services run on a single machine. Identical code to Phase 2. Used for development, testing and demonstration without any cloud cost.

```
docker-compose up -d
```

### Phase 2 — AWS ECS Fargate (~$80–120/month)

Production-like deployment on AWS. Infrastructure managed by Terraform. Key cost drivers:
- NAT Gateway: ~$30/month
- RDS db.t3.micro: ~$15/month
- ElastiCache cache.t3.micro: ~$13/month
- ECS Fargate tasks: ~$30/month (7 services at minimal sizing)

### Phase 3 — Full Production (Implementation Plan Target)

As described in `implementation-plan.md`:
- EKS with Horizontal Pod Autoscaler
- Amazon MSK (managed Kafka) with 3-AZ replication
- Aurora PostgreSQL (multi-AZ)
- Redis cluster mode
- SageMaker for predictive congestion ML
- WAF + Cognito auth
- GitLab CI/CD pipeline

---

## Technology Rationale

### Why Kafka over Kinesis?

Kafka was chosen for **vendor neutrality** and **local development parity**. The same Docker image runs locally and on ECS. Kinesis requires AWS SDK calls and has no free local equivalent. Kafka also provides 7-day configurable retention vs Kinesis's 24-hour default.

### Why Self-Hosted Kafka over MSK?

Amazon MSK (`kafka.t3.small` × 2 brokers) costs ~$300/month. Self-hosting on ECS Fargate with a single-node KRaft broker costs ~$15/month. For a development/demo deployment with low throughput, the tradeoff is appropriate.

### Why ECS Fargate over EC2 or EKS?

- No EC2 instance management, patching or sizing
- Per-task billing (pay for CPU/memory actually allocated)
- Simpler than EKS for this scale — no Kubernetes expertise required
- Native IAM integration per task
- Service Connect provides built-in service mesh without Istio complexity

### Why FastAPI over Flask/Django?

- Async I/O for non-blocking Redis/PostgreSQL reads
- Built-in OpenAPI schema generation
- Pydantic validation
- Production-ready with Uvicorn ASGI server

### Why Redis over DynamoDB for live cache?

- Sub-millisecond reads within VPC
- Built-in TTL per key (no scheduled cleanup jobs)
- Simple key-value model fits the use case perfectly
- `allkeys-lru` eviction handles memory pressure automatically
