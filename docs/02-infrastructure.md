# Infrastructure Guide

> [← Architecture](01-architecture-overview.md) | [Services →](03-services-guide.md)

---

## Table of Contents

- [VPC and Networking](#vpc-and-networking)
- [Security Groups](#security-groups)
- [IAM Roles and Policies](#iam-roles-and-policies)
- [Amazon ECR](#amazon-ecr)
- [Secrets Manager](#secrets-manager)
- [S3 Buckets](#s3-buckets)
- [Terraform Module Map](#terraform-module-map)
- [Resource Inventory](#resource-inventory)

---

## VPC and Networking

### VPC Layout

```
VPC: 10.0.0.0/16  (urbanmove-prod-vpc)
│
├── us-east-1a
│   ├── PUBLIC  subnet: 10.0.1.0/24  (urbanmove-prod-public-1)
│   └── PRIVATE subnet: 10.0.10.0/24 (urbanmove-prod-private-1)
│
└── us-east-1b
    ├── PUBLIC  subnet: 10.0.2.0/24  (urbanmove-prod-public-2)
    └── PRIVATE subnet: 10.0.20.0/24 (urbanmove-prod-private-2)
```

### Components by Subnet

| Subnet | Resources |
|---|---|
| Public (10.0.1.0/24) | Application Load Balancer, NAT Gateway EIP |
| Public (10.0.2.0/24) | Application Load Balancer (second AZ target) |
| Private (10.0.10.0/24) | ECS tasks, RDS (primary), Redis node |
| Private (10.0.20.0/24) | ECS tasks (overflow), RDS (subnet group) |

### Routing

**Public subnets** route `0.0.0.0/0` → Internet Gateway (`urbanmove-prod-igw`).
Instances with `map_public_ip_on_launch = true` get public IPs — the ALB uses this.

**Private subnets** route `0.0.0.0/0` → NAT Gateway (`urbanmove-prod-nat` in public-1).
ECS Fargate tasks in private subnets use this path for:
- Pulling Docker images from ECR
- Writing logs to CloudWatch
- Calling AWS APIs (Secrets Manager, S3)

```
Private ECS Task
      │
      ▼ 0.0.0.0/0
NAT Gateway (10.0.1.x, Elastic IP)
      │
      ▼
Internet Gateway
      │
      ▼
Internet (ECR, CloudWatch, Secrets Manager endpoints)
```

**Cost note:** The NAT Gateway costs ~$0.045/GB of data processed plus ~$32/month fixed. To reduce cost in dev, you can replace it with VPC Interface Endpoints for ECR, CloudWatch and Secrets Manager (~$7/month total).

### DNS Configuration

```hcl
resource "aws_vpc" "main" {
  enable_dns_support   = true   # enables Route53 resolver in VPC
  enable_dns_hostnames = true   # gives RDS/ElastiCache hostnames
}
```

ECS Service Connect uses the cluster's internal namespace for `kafka:9092`, `api:8000` etc. This is separate from Route53 and resolves within the cluster only.

---

## Security Groups

Security groups act as stateful virtual firewalls. Traffic is denied by default — only explicitly listed rules are allowed.

### ALB Security Group (`urbanmove-prod-alb-sg`)

```
INBOUND:
  TCP 80   from 0.0.0.0/0   (HTTP from internet)
  TCP 443  from 0.0.0.0/0   (HTTPS from internet — for future TLS)

OUTBOUND:
  ALL      to 0.0.0.0/0     (responses and health checks to ECS)
```

### ECS Security Group (`urbanmove-prod-ecs-sg`)

```
INBOUND:
  TCP 0-65535  from 10.0.0.0/16        (all inter-service comms within VPC)
  TCP 8000     from urbanmove-prod-alb-sg  (ALB → API only)

OUTBOUND:
  ALL          to 0.0.0.0/0            (ECR pulls, CloudWatch, S3, Secrets)
```

All ECS services (Kafka, simulator, API, alerts-processor, etc.) share this group. Services on different ports (9092, 8000, 6123) are all accessible within the VPC.

### MSK/Kafka Security Group (`urbanmove-prod-msk-sg`)

```
INBOUND:
  TCP 9092  from urbanmove-prod-ecs-sg    (Kafka plaintext from ECS)
  TCP 9094  from urbanmove-prod-ecs-sg    (Kafka TLS — reserved)
  TCP 9092-9094  from 10.0.0.0/16        (any VPC resource)

OUTBOUND:
  ALL       to 0.0.0.0/0
```

### RDS Security Group (`urbanmove-prod-rds-sg`)

```
INBOUND:
  TCP 5432  from urbanmove-prod-ecs-sg    (PostgreSQL from ECS only)
  TCP 5432  from 10.0.0.0/16             (any VPC resource — for jump hosts)

OUTBOUND:
  ALL       to 0.0.0.0/0
```

### Redis Security Group (`urbanmove-prod-redis-sg`)

```
INBOUND:
  TCP 6379  from urbanmove-prod-ecs-sg    (Redis from ECS only)
  TCP 6379  from 10.0.0.0/16             (any VPC resource)

OUTBOUND:
  ALL       to 0.0.0.0/0
```

### Security Group Relationship Diagram

```
Internet
   │
   │ :80/:443
   ▼
[alb-sg]
   │
   │ :8000
   ▼
[ecs-sg] ──── :5432 ──▶ [rds-sg]   ──▶ PostgreSQL
   │
   ├────────── :6379 ──▶ [redis-sg] ──▶ Redis
   │
   └────────── :9092 ──▶ [msk-sg]   ──▶ Kafka (also uses ecs-sg)
```

---

## IAM Roles and Policies

Two IAM roles are created per ECS service (shared):

### ECS Execution Role (`urbanmove-prod-ecs-execution-role`)

Used by the ECS **agent** (not your application code) to:
- Pull Docker images from ECR
- Write container logs to CloudWatch Logs
- Read secrets from Secrets Manager (injected as env vars)

```hcl
policies:
  - AmazonECSTaskExecutionRolePolicy  (AWS managed)
  - inline: ecr:GetAuthorizationToken
            ecr:BatchCheckLayerAvailability
            ecr:GetDownloadUrlForLayer
            ecr:BatchGetImage
  - inline: secretsmanager:GetSecretValue
            secretsmanager:DescribeSecret
  - inline: logs:CreateLogGroup
            logs:CreateLogStream
            logs:PutLogEvents
```

### ECS Task Role (`urbanmove-prod-ecs-task-role`)

Used by your **application code** at runtime:

```hcl
policies:
  - inline: logs:CreateLogStream
            logs:PutLogEvents
            logs:DescribeLogStreams
  - inline: s3:PutObject           # Flink checkpoint writes
            s3:GetObject
            s3:DeleteObject
            s3:ListBucket
  - inline: secretsmanager:GetSecretValue   # DB password reads
            secretsmanager:DescribeSecret
```

**Why two roles?** The execution role is assumed by the ECS infrastructure before your container starts. The task role is assumed by your container process. Separating them limits blast radius — a compromised app container cannot push to ECR or create log groups.

---

## Amazon ECR

Six repositories under `906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/`:

| Repository | Image | Built From |
|---|---|---|
| `urbanmove-prod/api` | FastAPI REST service | `api/Dockerfile` |
| `urbanmove-prod/simulator` | Vehicle telemetry generator | `simulator/Dockerfile` |
| `urbanmove-prod/alerts-processor` | Stream anomaly detector | `alerts-processor/Dockerfile` |
| `urbanmove-prod/kafka-connect` | Kafka Connect + JDBC plugin | `config/kafka-connect/Dockerfile` |
| `urbanmove-prod/kafka-broker` | Apache Kafka KRaft | `kafka-broker/Dockerfile` |
| `urbanmove-prod/flink` | Apache Flink + SQL jobs | `flink-jobs/Dockerfile` |

### Lifecycle Policy

Each repository keeps the **last 5 images** (by push date) and expires all older images. This prevents unbounded storage growth during frequent deployments.

```json
{
  "rules": [{
    "rulePriority": 1,
    "description": "Keep last 5 images",
    "selection": {
      "tagStatus": "any",
      "countType": "imageCountMoreThan",
      "countNumber": 5
    },
    "action": { "type": "expire" }
  }]
}
```

### Image Scanning

`scan_on_push = true` — every pushed image is automatically scanned for known CVEs using ECR's integrated Amazon Inspector engine. Results appear in the ECR console under "Scan Results".

### ECR Authentication

```bash
# Get token (valid 12 hours)
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin \
    906615255564.dkr.ecr.us-east-1.amazonaws.com

# Or use the Terraform output helper
$(terraform output -raw ecr_login_command)
```

---

## Secrets Manager

Two secrets store sensitive credentials:

### `urbanmove-prod/postgres`

```json
{
  "username": "urbanmove",
  "password": "<random 24-char>",
  "host": "urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com",
  "port": 5432,
  "dbname": "urbanmove"
}
```

ECS task definitions reference this secret:
```hcl
secrets = [
  { name = "DB_PASSWORD", valueFrom = "${aws_secretsmanager_secret.db.arn}:password::" }
]
```

The `DB_PASSWORD` env var is injected into the container at task start time. The application reads `os.getenv("DB_PASSWORD")`.

### `urbanmove-prod/redis`

```json
{
  "host": "urbanmove-prod-redis.dqlq1s.ng.0001.use1.cache.amazonaws.com",
  "port": 6379
}
```

Redis has no auth token — access is controlled entirely by the `redis-sg` security group. Only ECS tasks in `ecs-sg` can reach port 6379.

### Secret Rotation

Rotation is not currently configured (`recovery_window_in_days = 0`). For production, enable automatic rotation using the RDS-linked Lambda rotator provided by AWS.

---

## S3 Buckets

### `urbanmove-prod-flink-{account_id}`

Stores Apache Flink job checkpoints. Flink writes state snapshots here every 60 seconds. If a Flink TaskManager crashes, it recovers from the latest checkpoint rather than reprocessing all Kafka messages from the beginning.

Checkpoints path: `s3://urbanmove-prod-flink-906615255564/checkpoints/`

### `urbanmove-prod-kafka-logs-{account_id}`

Reserved for Kafka log archival (MSK log delivery). Currently empty since Kafka runs on ECS without native MSK log delivery. Can be used with a custom log shipper if needed.

---

## Terraform Module Map

```
aws/terraform/
│
├── main.tf          Provider config, AWS region, default tags, random suffix
├── variables.tf     All input variables with defaults and descriptions
│
├── vpc.tf           VPC + subnets + IGW + NAT + route tables + 5 security groups
├── iam.tf           Execution role + task role + inline policies
├── ecr.tf           6 ECR repositories + lifecycle policies
├── secrets.tf       DB secret + Redis secret (random password generation)
│
├── rds.tf           RDS PostgreSQL 15, subnet group, parameter group
├── elasticache.tf   Redis 7, replication group, subnet group, parameter group
│
├── msk.tf           Self-hosted Kafka task definition + ECS service + S3 buckets
├── ecs.tf           ECS cluster + 6 application services (simulator through Flink)
├── alb.tf           ALB + target group + listener + health check
│
├── cloudwatch.tf    Log groups + CloudWatch dashboard
├── monitoring.tf    18 CloudWatch metric alarms + SNS topic
│
└── outputs.tf       ~30 outputs (endpoints, ARNs, IDs, helper commands)
```

### Dependency Order

Terraform resolves dependencies automatically via `depends_on` and resource references, but the logical creation order is:

```
1. VPC + networking (vpc.tf)
2. IAM roles (iam.tf)
3. ECR repositories (ecr.tf)
4. Secrets + random password (secrets.tf)
5. RDS (rds.tf)           — needs VPC subnets, security groups
6. ElastiCache (elasticache.tf) — needs VPC subnets, security groups
7. ALB (alb.tf)           — needs VPC subnets, security groups
8. S3 buckets (msk.tf)    — no dependencies
9. ECS cluster (ecs.tf)   — needs everything above
10. Kafka service (msk.tf) — needs ECS cluster
11. Application services (ecs.tf) — need Kafka, RDS, Redis, ALB
12. CloudWatch (cloudwatch.tf, monitoring.tf) — needs ECS cluster
```

---

## Resource Inventory

Complete list of AWS resources managed by Terraform:

| Resource Type | Count | Names |
|---|---|---|
| VPC | 1 | urbanmove-prod-vpc |
| Subnets | 4 | public-1/2, private-1/2 |
| Internet Gateway | 1 | urbanmove-prod-igw |
| NAT Gateway | 1 | urbanmove-prod-nat |
| Elastic IP | 1 | urbanmove-prod-nat-eip |
| Route Tables | 2 | public-rt, private-rt |
| Security Groups | 5 | alb-sg, ecs-sg, msk-sg, rds-sg, redis-sg |
| IAM Roles | 2 | execution-role, task-role |
| ECR Repositories | 6 | api, simulator, alerts-processor, kafka-connect, kafka-broker, flink |
| RDS Instance | 1 | urbanmove-prod-postgres (db.t3.micro) |
| ElastiCache | 1 | urbanmove-prod-redis (cache.t3.micro) |
| ALB | 1 | urbanmove-prod-alb |
| Target Group | 1 | urbanmove-prod-api-tg |
| ECS Cluster | 1 | urbanmove-prod-cluster |
| ECS Task Definitions | 7 | kafka, simulator, alerts-processor, api, kafka-connect, flink-jm, flink-tm |
| ECS Services | 7 | (same names with urbanmove-prod- prefix) |
| S3 Buckets | 2 | flink-{account}, kafka-logs-{account} |
| Secrets Manager Secrets | 2 | postgres, redis |
| CloudWatch Log Groups | 8 | per-service + kafka + redis |
| CloudWatch Dashboard | 1 | urbanmove-prod-overview |
| CloudWatch Alarms | 18 | CPU, memory, RDS, Redis, ALB metrics |
| SNS Topic | 1 | urbanmove-prod-alerts |
| **Total** | **~80** | |
