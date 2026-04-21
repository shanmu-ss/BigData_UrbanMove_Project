# UrbanMove — Cloud-Native Smart Mobility Platform

> Real-time vehicle telemetry ingestion, stream processing, anomaly detection and REST API serving on AWS ECS Fargate with Terraform-managed infrastructure.

---

## Table of Contents

| # | Document | Description |
|---|---|---|
| 1 | [Architecture Overview](docs/01-architecture-overview.md) | System design, layers, component diagram, traffic flow |
| 2 | [Infrastructure Guide](docs/02-infrastructure.md) | AWS VPC, subnets, security groups, IAM, ECR, Secrets Manager |
| 3 | [Services Guide](docs/03-services-guide.md) | Deep-dive into every service: Kafka, API, simulator, alerts-processor, Flink, Redis, PostgreSQL |
| 4 | [Data Flow & Pipeline](docs/04-data-flow.md) | End-to-end message journey, Kafka topics, Kafka Connect, schema envelopes |
| 5 | [Configuration Reference](docs/05-configuration.md) | All environment variables, Terraform variables, Kafka tuning, Redis policies |
| 6 | [Deployment Guide](docs/06-deployment-guide.md) | Local Docker Compose setup, AWS Terraform provisioning, ECR push, ECS redeploy |
| 7 | [API Reference](docs/07-api-reference.md) | All REST endpoints, request/response schemas, example calls |
| 8 | [Monitoring & Observability](docs/08-monitoring.md) | CloudWatch dashboard, 18 alarms, log groups, metrics, SNS alerts |
| 9 | [Troubleshooting Guide](docs/09-troubleshooting.md) | Known issues, diagnostic commands, common failure patterns with fixes |
| 10 | [Code Walkthrough](docs/10-code-walkthrough.md) | Line-by-line explanation of key source files and Terraform modules |

---

## Quick Start

### Prerequisites

| Tool | Version | Purpose |
|---|---|---|
| Docker Desktop | ≥ 24 | Local development and image builds |
| Terraform | ≥ 1.6 | Infrastructure provisioning |
| AWS CLI | ≥ 2.x | AWS authentication and management |
| Python | ≥ 3.11 | Application runtime |

### Run Locally (Phase 1 — No AWS Cost)

```bash
# Clone and start all services
cd BigData_UrbanMove_Project
docker-compose up -d

# Verify
curl http://localhost:8000/health
curl http://localhost:8000/fleet/live
curl http://localhost:8000/stats/overview
```

Services available locally:

| Service | URL |
|---|---|
| FastAPI | http://localhost:8000 |
| Kafka UI | http://localhost:8080 |
| Grafana | http://localhost:3000 (admin/admin) |
| Prometheus | http://localhost:9090 |

### Deploy to AWS (Phase 2 — ECS Fargate)

```bash
# 1. Configure AWS credentials
aws configure

# 2. Provision infrastructure
cd aws/terraform
terraform init
terraform plan
terraform apply

# 3. Build and push all Docker images
cd ../..
ECR=$(terraform -chdir=aws/terraform output -raw ecr_registry_url)

for svc in api simulator alerts-processor kafka-connect; do
  docker build -t $ECR/urbanmove-prod/$svc:latest ./$svc
  docker push $ECR/urbanmove-prod/$svc:latest
done

# 4. Verify
ALB=$(terraform -chdir=aws/terraform output -raw api_endpoint)
curl http://$ALB/health
```

---

## Live AWS Endpoints (Current Deployment)

| Resource | Value |
|---|---|
| **API (public)** | `http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com` |
| **RDS PostgreSQL** | `urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com:5432` |
| **Redis** | `urbanmove-prod-redis.dqlq1s.ng.0001.use1.cache.amazonaws.com:6379` |
| **ECR Registry** | `906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/` |
| **ECS Cluster** | `urbanmove-prod-cluster` (us-east-1) |
| **CloudWatch Dashboard** | `urbanmove-prod-overview` |

---

## Application Layers at a Glance

```
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 6 — PRESENTATION                                         │
│  FastAPI REST (×2 replicas)  ←  Application Load Balancer       │
│  Public DNS: urbanmove-prod-alb-*.us-east-1.elb.amazonaws.com   │
└────────────────────────────┬────────────────────────────────────┘
                             │
         ┌───────────────────┼───────────────────┐
         ▼                                       ▼
┌─────────────────┐                   ┌──────────────────────┐
│  LAYER 5 — CACHE│                   │  LAYER 4 — STORAGE   │
│  Redis 7        │                   │  PostgreSQL 15 (RDS) │
│  Live positions │                   │  Events, alerts,     │
│  (5-min TTL)    │                   │  history, vehicles   │
└────────┬────────┘                   └──────────────────────┘
         │                                       ▲
         │ write                                 │ sink
         ▼                                       │
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 3 — STREAM PROCESSING                                    │
│  alerts-processor (Python/kafka-python)                         │
│  Flink JobManager + TaskManager                                 │
│  Rules: speed >80, temp >100°C, battery <15%, maintenance       │
└────────────────────────────┬────────────────────────────────────┘
                             │ consume
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 2 — MESSAGE BUS                                          │
│  Apache Kafka 3.7.1 (KRaft, ECS Fargate)                       │
│  Topics: vehicle.telemetry · alerts · congestion · traffic      │
│  Kafka Connect JDBC Sink → PostgreSQL                           │
└────────────────────────────┬────────────────────────────────────┘
                             │ publish
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 1 — DATA INGESTION                                       │
│  Vehicle Simulator (Python) — 50 vehicles, ~10 msg/s            │
│  Realistic GPS, speed, battery, engine temp, road segment       │
└─────────────────────────────────────────────────────────────────┘
                             │ runs on
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│  LAYER 0 — CLOUD INFRASTRUCTURE (Terraform-managed)            │
│  AWS ECS Fargate · VPC · RDS · ElastiCache · ALB               │
│  ECR · Secrets Manager · CloudWatch · S3 · IAM · SNS            │
└─────────────────────────────────────────────────────────────────┘
```

---

## Repository Structure

```
BigData_UrbanMove_Project/
│
├── README.md                          ← You are here
├── docker-compose.yml                 ← Local dev stack (Phase 1)
├── implementation-plan.md             ← Original 11-layer design doc
│
├── api/                               ← FastAPI REST service
│   ├── main.py                        ← Application entrypoint
│   ├── init_db.sql                    ← PostgreSQL schema + seed data
│   ├── Dockerfile
│   └── requirements.txt
│
├── simulator/                         ← Vehicle telemetry generator
│   ├── vehicle_simulator.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── alerts-processor/                  ← Stream anomaly detector
│   ├── processor.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── kafka-broker/                      ← Custom Kafka KRaft image
│   ├── kafka-start.sh                 ← Startup + topic creation script
│   └── Dockerfile
│
├── flink-jobs/                        ← Apache Flink SQL jobs
│   ├── segment_aggregation.sql
│   └── Dockerfile
│
├── config/
│   ├── kafka-connect/
│   │   └── connectors/                ← JDBC sink connector definitions
│   │       ├── jdbc-sink-vehicle-events.json
│   │       ├── jdbc-sink-congestion.json
│   │       └── jdbc-sink-alerts.json
│   ├── grafana/provisioning/          ← Grafana auto-provision
│   └── prometheus/                    ← Prometheus scrape config
│
├── scripts/                           ← Helper scripts
│   ├── start.sh
│   ├── create-topics.sh
│   ├── register-connectors.sh
│   └── validate-phase1.ps1
│
├── aws/terraform/                     ← All infrastructure as code
│   ├── main.tf                        ← Provider + locals
│   ├── variables.tf                   ← Input variables
│   ├── vpc.tf                         ← VPC, subnets, security groups
│   ├── msk.tf                         ← Self-hosted Kafka on ECS
│   ├── ecs.tf                         ← All application ECS services
│   ├── rds.tf                         ← PostgreSQL RDS
│   ├── elasticache.tf                 ← Redis cluster
│   ├── alb.tf                         ← Application Load Balancer
│   ├── iam.tf                         ← Roles and policies
│   ├── ecr.tf                         ← Container registries
│   ├── secrets.tf                     ← Secrets Manager entries
│   ├── monitoring.tf                  ← CloudWatch alarms + SNS
│   ├── cloudwatch.tf                  ← Dashboard and log groups
│   └── outputs.tf                     ← All Terraform outputs
│
└── docs/                              ← This documentation suite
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

## Technology Stack

| Layer | Technology | Managed By |
|---|---|---|
| Container Orchestration | AWS ECS Fargate | Terraform |
| Message Bus | Apache Kafka 3.7.1 (KRaft) | Custom Docker image on ECS |
| Stream Processing | Python kafka-python + Apache Flink 1.18 | ECS Fargate |
| REST API | Python FastAPI + Uvicorn | ECS Fargate |
| Relational DB | PostgreSQL 15 | RDS db.t3.micro |
| Cache | Redis 7 | ElastiCache cache.t3.micro |
| Load Balancing | AWS ALB | Terraform |
| Container Registry | Amazon ECR | Terraform |
| Secrets | AWS Secrets Manager | Terraform |
| Observability | CloudWatch Logs + Metrics + Alarms | Terraform |
| IaC | Terraform ≥ 1.6 | Manual `terraform apply` |

---

## Project Status

| Component | Status | Notes |
|---|---|---|
| Kafka Broker | Running | KRaft mode, ECS Service Connect |
| Vehicle Simulator | Running | 50 vehicles, continuous telemetry |
| Alerts Processor | Running | Live Redis cache + alert generation |
| Kafka Connect | Running | JDBC sink active, 57k+ PostgreSQL rows |
| Flink JM/TM | Running | Checkpoints to S3 |
| FastAPI (×2) | Running | Both ALB targets healthy |
| RDS PostgreSQL | Available | Private subnet, encrypted |
| Redis | Available | Private subnet, LRU policy |
| ALB | Active | Port 80, internet-facing |
| CloudWatch | Active | 18 alarms, 0 in ALARM state |
