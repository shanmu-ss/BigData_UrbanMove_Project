# UrbanMove — Cloud-Native Smart Mobility Platform

> **Real-time vehicle telemetry ingestion, stream processing, anomaly detection and REST API serving on AWS ECS Fargate — fully managed with Terraform.**

[![Platform](https://img.shields.io/badge/Platform-AWS%20ECS%20Fargate-orange)](https://aws.amazon.com/ecs/)
[![Kafka](https://img.shields.io/badge/Kafka-3.7.1%20KRaft-blue)](https://kafka.apache.org/)
[![Flink](https://img.shields.io/badge/Flink-1.18-red)](https://flink.apache.org/)
[![IaC](https://img.shields.io/badge/IaC-Terraform%201.6+-purple)](https://www.terraform.io/)
[![Python](https://img.shields.io/badge/Python-3.11-green)](https://python.org/)

---

## Documentation Suite

| # | Document | Description |
|---|---|---|
| 1 | [Architecture Overview](docs/01-architecture-overview.md) | System design, application layers, full architecture diagram, traffic flow |
| 2 | [Infrastructure Guide](docs/02-infrastructure.md) | AWS VPC, subnets, security groups, IAM, ECR, Secrets Manager, Terraform map |
| 3 | [Services Guide](docs/03-services-guide.md) | Deep-dive: Kafka, API, simulator, alerts-processor, Flink, Redis, PostgreSQL |
| 4 | [Data Flow & Pipeline](docs/04-data-flow.md) | End-to-end message journey, topics, Connect schema envelopes, Redis cache |
| 5 | [Configuration Reference](docs/05-configuration.md) | All env vars, Terraform variables, Kafka tuning, Redis memory policies |
| 6 | [Deployment Guide](docs/06-deployment-guide.md) | Local Docker Compose, AWS Terraform provisioning, ECR push, ECS redeploy |
| 7 | [API Reference](docs/07-api-reference.md) | All REST endpoints, request/response schemas, example `curl` calls |
| 8 | [Monitoring & Observability](docs/08-monitoring.md) | CloudWatch dashboard, 18 alarms, log groups, metrics, SNS |
| 9 | [Troubleshooting Guide](docs/09-troubleshooting.md) | Diagnosed issues, diagnostic commands, failure patterns with root causes |
| 10 | [Code Walkthrough](docs/10-code-walkthrough.md) | Line-by-line explanation of every source file and Terraform module |

---

## Application Layers

```
╔═══════════════════════════════════════════════════════════════════════╗
║  LAYER 6 — PRESENTATION                                               ║
║  FastAPI REST (×2 replicas)  ←  Application Load Balancer (port 80)  ║
║  Public: urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com   ║
║  Endpoints: /health  /fleet/live  /stats/overview  /alerts/recent     ║
╠═══════════════════════════════════════════════════════════════════════╣
║                   ↓ reads                        ↓ reads             ║
╠══════════════════════════╦════════════════════════════════════════════╣
║  LAYER 5 — CACHE         ║  LAYER 4 — STORAGE                        ║
║  Redis 7 (ElastiCache)   ║  PostgreSQL 15 (RDS db.t3.micro)          ║
║  Key: fleet:live:{id}    ║  Tables: vehicle_events  alerts            ║
║  TTL: 300s (5-min)       ║          congestion_snapshots  trips       ║
║  Policy: allkeys-lru     ║  Views:  vw_live_fleet  vw_congestion_*   ║
╠══════════════════════════╩════════════════════════════════════════════╣
║  LAYER 3 — STREAM PROCESSING                                          ║
║  ┌─────────────────────────────┐  ┌───────────────────────────────┐  ║
║  │  alerts-processor (Python)  │  │  Apache Flink 1.18 (JM + TM)  │  ║
║  │  Rules engine:              │  │  1-min tumbling windows        │  ║
║  │  speed > 80 km/h → alert   │  │  Segment congestion scoring    │  ║
║  │  temp  > 100°C  → alert    │  │  S3 checkpoints every 60s     │  ║
║  │  battery < 15%  → alert    │  │                               │  ║
║  └──────────────┬──────────────┘  └──────────────┬────────────────┘  ║
║                 │ write                           │ write             ║
║                 ▼ Redis + alerts topic            ▼ congestion topic  ║
╠═══════════════════════════════════════════════════════════════════════╣
║  LAYER 2 — MESSAGE BUS                                                ║
║  Apache Kafka 3.7.1 — KRaft mode (no ZooKeeper), ECS Fargate         ║
║  DNS alias: kafka:9092  (ECS Service Connect)                         ║
║  ┌──────────────────────────────────────────────────────────────┐     ║
║  │ Topic                         │ Partitions │ Producers       │     ║
║  │ urbanmove.vehicle.telemetry   │     3      │ simulator       │     ║
║  │ urbanmove.alerts              │     3      │ alerts-processor│     ║
║  │ urbanmove.congestion          │     3      │ Flink           │     ║
║  │ urbanmove.traffic.events      │     3      │ simulator       │     ║
║  │ _connect-configs/offsets/status│  1/25/5  │ kafka-connect   │     ║
║  └──────────────────────────────────────────────────────────────┘     ║
║  Kafka Connect (distributed) — JDBC Sink → PostgreSQL                ║
╠═══════════════════════════════════════════════════════════════════════╣
║  LAYER 1 — DATA INGESTION                                             ║
║  Vehicle Simulator (Python)                                           ║
║  50 vehicles × ~10 events/sec = ~500 events/sec                       ║
║  Telemetry: GPS · speed · battery · engine temp · road segment        ║
║  Schema envelope wrapped for Kafka Connect JDBC Sink compatibility    ║
╠═══════════════════════════════════════════════════════════════════════╣
║  LAYER 0 — CLOUD INFRASTRUCTURE (Terraform-managed)                  ║
║  AWS ECS Fargate · VPC 10.0.0.0/16 · 2 AZs · NAT Gateway            ║
║  RDS PostgreSQL · ElastiCache Redis · ALB · ECR · Secrets Manager     ║
║  CloudWatch (logs + metrics + 18 alarms) · S3 · IAM · SNS            ║
╚═══════════════════════════════════════════════════════════════════════╝
```

---

## Repository Structure

```
BigDataFinalProject/
│
├── README.md                          ← You are here (project index)
├── docker-compose.yml                 ← Local dev stack (Phase 1 — all 11 services)
├── implementation-plan.md             ← Original 11-layer design specification
├── .env                               ← Local environment overrides
│
├── api/                               ← FastAPI REST service (Layer 6)
│   ├── main.py                        ← 9 endpoints: /health /fleet /congestion /alerts /route
│   ├── init_db.sql                    ← PostgreSQL schema + seed (50 vehicles, 4 users, views)
│   ├── Dockerfile                     ← python:3.11-slim + uvicorn
│   └── requirements.txt               ← fastapi uvicorn psycopg2-binary redis
│
├── simulator/                         ← Vehicle telemetry generator (Layer 1)
│   ├── vehicle_simulator.py           ← 50-vehicle fleet, GPS physics model, Kafka producer
│   ├── Dockerfile
│   └── requirements.txt               ← kafka-python
│
├── alerts-processor/                  ← Stream anomaly detector (Layer 3)
│   ├── processor.py                   ← Rule engine, Redis cache writer, alerts producer
│   ├── Dockerfile
│   └── requirements.txt               ← kafka-python redis
│
├── kafka-broker/                      ← Self-hosted Kafka KRaft (Layer 2)
│   ├── kafka-start.sh                 ← Generates server.properties, formats storage, creates topics
│   └── Dockerfile                     ← apache/kafka:3.7.1 + CRLF strip + entrypoint
│
├── flink-jobs/                        ← Apache Flink stream jobs (Layer 3)
│   ├── segment_aggregation.sql        ← 1-min tumbling window per road segment
│   └── Dockerfile                     ← flink:1.18 + SQL runner
│
├── config/
│   ├── kafka-connect/
│   │   ├── Dockerfile                 ← apache/kafka:3.7.1 + JDBC connector + PostgreSQL driver
│   │   ├── docker-entrypoint.sh       ← Generates connect-distributed.properties + registers 3 sinks
│   │   └── connectors/
│   │       ├── jdbc-sink-vehicle-events.json
│   │       ├── jdbc-sink-congestion.json
│   │       └── jdbc-sink-alerts.json
│   ├── grafana/provisioning/          ← Auto-provisioned dashboards and datasources
│   └── prometheus/prometheus.yml      ← Scrape config for local Prometheus
│
├── init/
│   └── postgres/01_init.sql           ← Same schema as api/init_db.sql (used by Docker Compose)
│
├── scripts/
│   ├── create-topics.sh               ← Manual topic creation helper
│   ├── register-connectors.sh         ← Manual connector registration helper
│   └── validate-phase1.ps1            ← Phase 1 validation script
│
├── aws/
│   ├── DEPLOY.md                      ← Quick AWS deployment reference
│   └── terraform/                     ← All infrastructure as code
│       ├── main.tf                    ← Provider, backend, locals
│       ├── variables.tf               ← All input variables with defaults
│       ├── vpc.tf                     ← VPC + subnets + IGW + NAT + 5 security groups
│       ├── iam.tf                     ← Execution role + task role + policies
│       ├── ecr.tf                     ← 6 ECR repos + lifecycle + scan-on-push
│       ├── secrets.tf                 ← Secrets Manager + random password
│       ├── rds.tf                     ← PostgreSQL 15 RDS db.t3.micro
│       ├── elasticache.tf             ← Redis 7 cache.t3.micro
│       ├── alb.tf                     ← ALB + target group + listener
│       ├── msk.tf                     ← Self-hosted Kafka ECS task + S3 buckets
│       ├── ecs.tf                     ← ECS cluster + 6 application services
│       ├── cloudwatch.tf              ← Log groups + dashboard
│       ├── monitoring.tf              ← 18 CloudWatch alarms + SNS
│       ├── outputs.tf                 ← ~30 outputs (endpoints, ARNs, helper commands)
│       └── variables.tf               ← Terraform input variables
│
└── docs/                              ← This documentation suite (10 files)
    ├── 01-architecture-overview.md
    ├── 02-infrastructure.md
    ├── 03-services-guide.md
    ├── 04-data-flow.md
    ├── 05-configuration.md
    ├── 06-deployment-guide.md
    ├── 07-api-reference.md
    ├── 08-monitoring.md
    ├── 09-troubleshooting.md
    └── 10-code-walkthrough.md
```

---

## Quick Start

### Prerequisites

| Tool | Min Version | Purpose |
|---|---|---|
| Docker Desktop | ≥ 24 | Local development and image builds |
| Terraform | ≥ 1.6 | Infrastructure provisioning |
| AWS CLI | ≥ 2.x | AWS authentication and management |
| Python | ≥ 3.11 | Application runtime (local) |

### Run Locally — Phase 1 ($0 AWS cost)

```bash
# Clone repository
git clone <repo-url> && cd BigDataFinalProject

# Start all 11 services
docker-compose up -d

# Wait ~60s for Kafka and PostgreSQL to initialize, then verify
curl http://localhost:8000/health
# Expected: {"status":"ok","checks":{"postgres":"ok","redis":"ok"}}

curl http://localhost:8000/fleet/live
# Expected: {"count":50,"vehicles":[...]}

curl http://localhost:8000/stats/overview
# Expected: {"total_events":NNN,"active_vehicles":50,...}
```

**Local service URLs:**

| Service | URL |
|---|---|
| FastAPI REST | http://localhost:8000 |
| FastAPI Docs | http://localhost:8000/docs |
| Kafka UI | http://localhost:8080 |
| Flink Web UI | http://localhost:8082 |
| Grafana | http://localhost:3000 (admin/admin) |
| Prometheus | http://localhost:9090 |

### Deploy to AWS — Phase 2

```bash
# 1. Configure AWS credentials
aws configure

# 2. Provision all ~80 AWS resources
cd aws/terraform
terraform init
terraform apply      # takes ~10-15 min (RDS + ElastiCache)

# 3. Authenticate Docker to ECR
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin \
    906615255564.dkr.ecr.us-east-1.amazonaws.com

# 4. Build and push all images
ECR="906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod"
for SVC in api simulator alerts-processor; do
  docker build -t $ECR/$SVC:latest ./$SVC && docker push $ECR/$SVC:latest
done
docker build -t $ECR/kafka-connect:latest ./config/kafka-connect && docker push $ECR/kafka-connect:latest
docker build -t $ECR/kafka-broker:latest  ./kafka-broker           && docker push $ECR/kafka-broker:latest
docker build -t $ECR/flink:latest         ./flink-jobs              && docker push $ECR/flink:latest

# 5. Verify
ALB=$(terraform output -raw api_endpoint)
curl http://$ALB/health
```

---

## Live AWS Endpoints

| Resource | Value |
|---|---|
| **API (public)** | `http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com` |
| **RDS PostgreSQL** | `urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com:5432` |
| **Redis** | `urbanmove-prod-redis.dqlq1s.ng.0001.use1.cache.amazonaws.com:6379` |
| **ECR Registry** | `906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/` |
| **ECS Cluster** | `urbanmove-prod-cluster` (us-east-1) |
| **CloudWatch Dashboard** | `urbanmove-prod-overview` |

---

## Technology Stack

| Layer | Technology | Version | Managed By |
|---|---|---|---|
| Container Orchestration | AWS ECS Fargate | — | Terraform |
| Message Bus | Apache Kafka (KRaft) | 3.7.1 | Custom Docker → ECS |
| Stream Processing | Apache Flink SQL | 1.18 | ECS Fargate |
| Alerts Engine | Python kafka-python | — | ECS Fargate |
| REST API | Python FastAPI + Uvicorn | — | ECS Fargate (×2) |
| Relational DB | PostgreSQL | 15 | RDS db.t3.micro |
| Cache | Redis | 7 | ElastiCache cache.t3.micro |
| Load Balancing | AWS ALB | — | Terraform |
| Container Registry | Amazon ECR | — | Terraform |
| Secrets | AWS Secrets Manager | — | Terraform |
| Observability | CloudWatch Logs + Metrics + Alarms | — | Terraform |
| Infrastructure as Code | Terraform | ≥ 1.6 | Manual `apply` |

---

## Service-to-Service Communication

```
Simulator ──publish──▶ Kafka (kafka:9092 via Service Connect)
                              │
              ┌───────────────┼───────────────────┐
              ▼               ▼                   ▼
     alerts-processor    kafka-connect        Flink JM/TM
     (group: alerts-    (JDBC Sink ×3)       (segment agg)
      processor)              │                   │
          │                   ▼                   ▼
     ┌────┴──────┐      PostgreSQL            Kafka topic:
     ▼           ▼      vehicle_events     urbanmove.congestion
   Redis      Kafka     alerts                   │
 fleet:live   alerts    congestion_snaps         ▼
   cache      topic                        kafka-connect
     ▲                                     congestion sink
     │                                          │
     └────────────────────────────────────────  ▼
                                          PostgreSQL
              FastAPI (×2)                congestion_snapshots
              reads Redis + PostgreSQL
              serves HTTP via ALB
```

---

## Project Status

| Component | Status | Details |
|---|---|---|
| Kafka Broker (KRaft) | ✅ Running | `kafka:9092` via Service Connect, 6 topics created |
| Vehicle Simulator | ✅ Running | 50 vehicles, 235k+ events published |
| Alerts Processor | ✅ Running | Redis cache live (50 vehicles), generating alerts |
| Kafka Connect | ⚙️ Redeploying | JDBC sink — recovering from topic cleanup.policy fix |
| Flink JM + TM | ✅ Running | Checkpoints to S3 |
| FastAPI (×2) | ✅ Running | Both ALB targets healthy, `/health` → OK |
| RDS PostgreSQL | ✅ Available | 57k+ vehicle events stored, alerts present |
| Redis | ✅ Available | 50 live vehicle keys (5-min TTL) |
| ALB | ✅ Active | Port 80, internet-facing |
| CloudWatch | ✅ Active | 18 alarms — 0 in ALARM state |

> **Note on Kafka Connect:** The `_connect-offsets` topic was auto-created with `cleanup.policy=delete` instead of `compact` (because `auto.create.topics.enable=true` was temporarily set during broker recovery). Fixed by reverting to `auto.create.topics.enable=false` so kafka-start.sh controls topic creation with correct policies. Kafka Connect redeploying.

---

## Cost Estimate (Phase 2 — AWS)

| Resource | Instance | Cost/month |
|---|---|---|
| NAT Gateway | — | ~$32 |
| ECS Fargate (7 tasks) | 0.5–1 vCPU each | ~$30 |
| RDS PostgreSQL | db.t3.micro | ~$15 |
| ElastiCache Redis | cache.t3.micro | ~$13 |
| ALB | — | ~$18 |
| S3 + ECR + CloudWatch | — | ~$5 |
| **Total** | | **~$113/month** |
