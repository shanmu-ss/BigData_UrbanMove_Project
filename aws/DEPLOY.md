# UrbanMove — AWS Cloud Deployment Guide

## Architecture Overview

```
Internet
    |
    v
[ALB :80]
    |
    v
[ECS Fargate — FastAPI :8000] x2
    |
    +---> [RDS PostgreSQL 15] (vehicle_events, alerts, congestion)
    +---> [ElastiCache Redis 7] (live fleet cache, 5-min TTL)

[ECS Fargate — Simulator]
    |
    v
[MSK (Managed Kafka)] <---- [ECS — Alerts Processor]
    |                              |
    |                              +---> Redis (live positions)
    |                              +---> MSK (urbanmove.alerts)
    |
    v
[ECS — Kafka Connect JDBC Sink]
    |
    v
[RDS PostgreSQL]

[ECS — Flink JobManager + TaskManager]
    |--- reads urbanmove.vehicle.telemetry
    |--- writes urbanmove.flink.segment_aggregates
    |--- checkpoints to S3
```

## Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| AWS CLI | >= 2.x | https://aws.amazon.com/cli/ |
| Terraform | >= 1.6 | https://terraform.io |
| Docker Desktop | >= 4.x | https://docker.com |
| psql (PostgreSQL client) | >= 15 | Bundled with PostgreSQL |

## Step-by-Step Deployment

### 1. Configure AWS credentials

```bash
aws configure
# or use environment variables:
# $env:AWS_ACCESS_KEY_ID = "..."
# $env:AWS_SECRET_ACCESS_KEY = "..."
# $env:AWS_DEFAULT_REGION = "us-east-1"
```

### 2. Create Terraform variables

```powershell
Copy-Item aws\terraform\terraform.tfvars.example aws\terraform\terraform.tfvars
# Edit aws\terraform\terraform.tfvars with your values
```

### 3. Run full automated deployment

```powershell
# Full deployment (Terraform + build images + init DB + register connectors):
.\aws\scripts\deploy.ps1 -Region us-east-1

# Skip "are you sure" prompt:
.\aws\scripts\deploy.ps1 -AutoApprove

# Skip docker build (use existing local images):
.\aws\scripts\deploy.ps1 -SkipBuild

# Skip Terraform (infra already exists, just deploy app):
.\aws\scripts\deploy.ps1 -SkipTerraform
```

### 4. Validate the deployment

```powershell
.\aws\scripts\validate-aws.ps1 -Region us-east-1
```

### 5. Push images only (re-deploy after code changes)

```powershell
.\aws\scripts\push-images.ps1 -Region us-east-1 -Tag latest
```

## Terraform Files

| File | Purpose |
|------|---------|
| `main.tf` | Provider, locals |
| `variables.tf` | All input variables with defaults |
| `vpc.tf` | VPC, subnets, IGW, NAT GW, security groups |
| `secrets.tf` | Secrets Manager (DB + Redis passwords) |
| `msk.tf` | MSK Kafka cluster + S3 buckets |
| `rds.tf` | RDS PostgreSQL 15 |
| `elasticache.tf` | ElastiCache Redis 7 |
| `ecr.tf` | ECR repositories |
| `iam.tf` | ECS execution + task IAM roles |
| `alb.tf` | Application Load Balancer |
| `ecs.tf` | ECS cluster + 6 Fargate services |
| `cloudwatch.tf` | Dashboards + metric alarms |
| `outputs.tf` | All output values |
| `terraform.tfvars.example` | Variables template |

## Key Endpoints (after deploy)

| Endpoint | Description |
|----------|-------------|
| `http://<ALB_DNS>/health` | API health check |
| `http://<ALB_DNS>/stats/overview` | Fleet statistics |
| `http://<ALB_DNS>/fleet/live` | Live vehicle positions |
| `http://<ALB_DNS>/alerts/recent` | Recent alerts |
| `http://<ALB_DNS>/congestion/hotspots` | Traffic hotspots |

## Cost Estimate (us-east-1, ~730 hrs/month)

| Service | Instance | Monthly Cost |
|---------|----------|-------------|
| MSK | 2x kafka.t3.small | ~$120 |
| RDS | db.t3.medium | ~$60 |
| ElastiCache | cache.t3.micro | ~$15 |
| ECS Fargate | 6 services | ~$80 |
| ALB | 1 instance | ~$20 |
| NAT Gateway | 1 instance | ~$35 |
| S3 | ~10 GB | ~$1 |
| **Total** | | **~$331/month** |

> Tip: Use `FARGATE_SPOT` in `ecs.tf` for simulator/flink-tm to cut costs by ~70%.

## Teardown

```powershell
Set-Location aws\terraform
terraform destroy -auto-approve
```

> Warning: This will delete all data including RDS and S3 buckets (both have `force_destroy = true`).
