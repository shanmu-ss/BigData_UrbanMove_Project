# Deployment Guide

> [← Configuration](05-configuration.md) | [API Reference →](07-api-reference.md)

---

## Table of Contents

- [Prerequisites](#prerequisites)
- [Phase 1 — Local Docker Compose](#phase-1--local-docker-compose)
- [Phase 2 — AWS Deployment](#phase-2--aws-deployment)
  - [Step 1: AWS Authentication](#step-1-aws-authentication)
  - [Step 2: Provision Infrastructure with Terraform](#step-2-provision-infrastructure-with-terraform)
  - [Step 3: Build and Push Docker Images](#step-3-build-and-push-docker-images)
  - [Step 4: Verify Deployments](#step-4-verify-deployments)
- [Updating a Running Service](#updating-a-running-service)
- [Scaling Services](#scaling-services)
- [Tearing Down](#tearing-down)
- [CI/CD Pipeline (Recommended)](#cicd-pipeline-recommended)

---

## Prerequisites

Install and configure these tools before deploying:

```bash
# Verify tool versions
terraform  --version   # >= 1.6.0
aws        --version   # >= 2.0.0
docker     --version   # >= 24.0.0
python3    --version   # >= 3.11
```

AWS credentials must be configured with permissions for:
- ECS, ECR, RDS, ElastiCache, ALB, VPC, IAM, S3, Secrets Manager, CloudWatch

```bash
# Recommended: use named profile
aws configure --profile urbanmove
export AWS_PROFILE=urbanmove

# Verify identity
aws sts get-caller-identity
```

---

## Phase 1 — Local Docker Compose

The complete stack runs locally with zero AWS cost. All services mirror the AWS architecture.

### First-Time Setup

```bash
cd BigData_UrbanMove_Project

# 1. Copy environment file
cp .env.example .env
# Edit .env if needed (defaults work out of the box)

# 2. Start all services
docker-compose up -d

# 3. Wait ~30 seconds for Kafka and PostgreSQL to initialize, then verify
curl http://localhost:8000/health
```

Expected response:
```json
{"status": "healthy", "postgres": "ok", "redis": "ok", "timestamp": "..."}
```

### Service Startup Order

Docker Compose uses `depends_on` with `condition: service_healthy` to enforce this order:

```
postgres (healthy) ──┐
redis    (healthy) ──┤──▶ api
kafka    (healthy) ──┤──▶ simulator
                     └──▶ kafka-connect ──▶ alerts-processor
                          flink-jobmanager ──▶ flink-taskmanager
```

### Verify the Full Pipeline

```bash
# Check all containers are running
docker-compose ps

# Tail logs of a specific service
docker-compose logs -f alerts-processor

# Check vehicle telemetry is flowing
docker-compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic urbanmove.vehicle.telemetry \
  --max-messages 3

# Check live fleet via API
curl http://localhost:8000/fleet/live | python3 -m json.tool

# Check PostgreSQL row count
docker-compose exec postgres psql -U urbanmove -d urbanmove \
  -c "SELECT COUNT(*) FROM vehicle_events;"
```

### Local Service URLs

| Service | URL | Credentials |
|---|---|---|
| FastAPI | http://localhost:8000 | — |
| FastAPI Docs | http://localhost:8000/docs | — |
| Kafka UI | http://localhost:8080 | — |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Flink UI | http://localhost:8081 | — |

### Stopping and Cleanup

```bash
# Stop all (preserves data volumes)
docker-compose down

# Stop and remove all volumes (clean slate)
docker-compose down -v

# Rebuild a specific service after code change
docker-compose up -d --build api
```

---

## Phase 2 — AWS Deployment

### Step 1: AWS Authentication

```bash
# Option A: AWS credentials file (recommended for development)
aws configure
# Enter: Access Key ID, Secret Access Key, Region (us-east-1), Output (json)

# Option B: Environment variables (for CI/CD)
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=us-east-1

# Option C: IAM role (for EC2/CodeBuild — no long-term credentials)
# Automatically assumed from instance metadata

# Verify
aws sts get-caller-identity
```

### Step 2: Provision Infrastructure with Terraform

```bash
cd aws/terraform

# Initialize providers and modules
terraform init

# Review what will be created (~80 resources)
terraform plan -out=tfplan

# Apply (takes ~10-15 minutes)
terraform apply tfplan
```

**Critical outputs after apply:**

```bash
# Save these — you'll need them for Docker push and verification
terraform output api_endpoint          # ALB DNS name
terraform output ecr_registry_url      # ECR base URL
terraform output kafka_bootstrap_brokers
terraform output rds_endpoint
terraform output redis_endpoint
```

### What Terraform Creates (in order)

1. **VPC** + 4 subnets + Internet Gateway + NAT Gateway + route tables
2. **Security groups** (alb, ecs, msk, rds, redis)
3. **IAM roles** (execution, task)
4. **ECR repositories** (6 repos)
5. **Secrets Manager** secrets + random DB password
6. **RDS PostgreSQL** (5-7 min to provision)
7. **ElastiCache Redis** (3-5 min to provision)
8. **ALB** + target group + listener
9. **S3 buckets** (Flink checkpoints, Kafka logs)
10. **ECS cluster** + service discovery namespace
11. **Kafka ECS task + service**
12. **6 application ECS services**
13. **CloudWatch** log groups + dashboard + 18 alarms
14. **SNS topic** for alarm notifications

### Step 3: Build and Push Docker Images

After infrastructure is provisioned, build and push all application images:

```bash
# From project root
cd ../..

# Authenticate Docker to ECR (token valid 12 hours)
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin \
    906615255564.dkr.ecr.us-east-1.amazonaws.com

# Set ECR base URL
ECR="906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod"

# Build and push each service
for SERVICE in api simulator alerts-processor; do
  echo "=== Building $SERVICE ==="
  docker build -t $ECR/$SERVICE:latest ./$SERVICE
  docker push $ECR/$SERVICE:latest
done

# Kafka Connect (custom Dockerfile in config/)
docker build -t $ECR/kafka-connect:latest ./config/kafka-connect
docker push $ECR/kafka-connect:latest

# Kafka broker (CRITICAL: strip CRLF line endings)
docker build -t $ECR/kafka-broker:latest ./kafka-broker
docker push $ECR/kafka-broker:latest

# Flink
docker build -t $ECR/flink:latest ./flink-jobs
docker push $ECR/flink:latest
```

### CRLF Warning for kafka-broker

The `kafka-start.sh` script must have Unix (LF) line endings. The Dockerfile handles this automatically:

```dockerfile
RUN sed -i 's/\r//' /usr/local/bin/kafka-start.sh && chmod +x /usr/local/bin/kafka-start.sh
```

If you edit `kafka-start.sh` on Windows, verify the fix is in place before pushing.

### Step 4: Verify Deployments

After pushing images, ECS will automatically pull and start new tasks. Wait ~2 minutes, then verify:

```bash
ALB="urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com"

# 1. Health check
curl http://$ALB/health
# Expected: {"status":"healthy","postgres":"ok","redis":"ok",...}

# 2. Live fleet (populated after ~60s of simulator running)
curl http://$ALB/fleet/live
# Expected: {"count":50,"vehicles":[...]}

# 3. Stats overview
curl http://$ALB/stats/overview
# Expected: {"total_events":NNN,"active_vehicles":50,"alerts_last_hour":N,...}

# 4. Recent alerts
curl http://$ALB/alerts/recent
# Expected: {"count":50,"alerts":[...]}

# 5. Check all ECS services are running
aws ecs list-services --cluster urbanmove-prod-cluster --region us-east-1
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-kafka urbanmove-prod-api urbanmove-prod-simulator \
             urbanmove-prod-alerts-processor urbanmove-prod-kafka-connect \
             urbanmove-prod-flink-jm urbanmove-prod-flink-tm \
  --region us-east-1 \
  --query "services[*].{name:serviceName,running:runningCount,desired:desiredCount,status:status}"
```

All services should show `running == desired`.

---

## Updating a Running Service

When you change application code:

### 1. Rebuild and Push the Image

```bash
# Example: updating the API
ECR="906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod"
docker build -t $ECR/api:latest ./api
docker push $ECR/api:latest
```

### 2. Force a New Deployment

```bash
aws ecs update-service \
  --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-api \
  --force-new-deployment \
  --region us-east-1
```

ECS pulls the new `latest` image, starts new tasks, runs health checks, then terminates old tasks. Zero downtime for the API service (2 replicas ensure one is always healthy).

### 3. Monitor the Rollout

```bash
# Watch deployment progress
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-api \
  --region us-east-1 \
  --query "services[0].deployments[*].{status:status,running:runningCount,pending:pendingCount}"
```

Wait until there is exactly 1 deployment with status `PRIMARY`, `runningCount=2`, `pendingCount=0`.

### 4. Service-Specific Redeploy Order

When updating Kafka, redeploy dependent services afterwards to reconnect:

```bash
# 1. Redeploy Kafka first
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka --force-new-deployment --region us-east-1

# 2. Wait for Kafka to reach steady state (~2 minutes)

# 3. Redeploy consumers
for SVC in urbanmove-prod-simulator urbanmove-prod-alerts-processor urbanmove-prod-kafka-connect; do
  aws ecs update-service --cluster urbanmove-prod-cluster \
    --service $SVC --force-new-deployment --region us-east-1
done
```

---

## Scaling Services

### Scale API replicas

```bash
# Scale up to 4 replicas
aws ecs update-service \
  --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-api \
  --desired-count 4 \
  --region us-east-1
```

Or update the Terraform variable and re-apply:

```hcl
# terraform.tfvars
api_desired_count = 4
```

```bash
terraform apply -target=aws_ecs_service.api
```

### Scale Simulator (more vehicles)

```bash
# Update the environment variable via new task definition
# OR use terraform.tfvars:
simulator_vehicle_count     = 100
simulator_events_per_second = 20
```

Then `terraform apply -target=aws_ecs_task_definition.simulator` followed by `--force-new-deployment`.

### Auto Scaling (Production Recommendation)

Add Application Auto Scaling to `ecs.tf`:

```hcl
resource "aws_appautoscaling_target" "api" {
  max_capacity       = 10
  min_capacity       = 2
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.api.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  service_namespace  = "ecs"
}

resource "aws_appautoscaling_policy" "api_cpu" {
  name               = "api-cpu-scaling"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.api.resource_id
  scalable_dimension = aws_appautoscaling_target.api.scalable_dimension
  service_namespace  = aws_appautoscaling_target.api.service_namespace

  target_tracking_scaling_policy_configuration {
    target_value = 70.0
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
  }
}
```

---

## Tearing Down

### Remove All AWS Resources

```bash
cd aws/terraform

# Destroy everything (irreversible)
terraform destroy

# Confirm by typing "yes" when prompted
```

**Order of destruction:** Terraform resolves reverse dependencies automatically. ECS services are stopped before RDS is deleted, etc.

**Warning:** This deletes:
- All data in RDS (no automated backups with `backup_retention_period = 0`)
- All ECR images
- All CloudWatch logs
- All S3 objects in Flink/Kafka buckets

### Preserve Data Before Destroy

```bash
# Export PostgreSQL data
PGPASSWORD=$(aws secretsmanager get-secret-value \
  --secret-id urbanmove-prod/postgres \
  --query SecretString --output text | python3 -c "import json,sys; print(json.load(sys.stdin)['password'])") \
pg_dump -h urbanmove-prod-postgres.cwxaagoc8l9x.us-east-1.rds.amazonaws.com \
  -U urbanmove -d urbanmove > urbanmove_backup.sql

# Export CloudWatch logs to S3 (then download)
aws logs create-export-task \
  --log-group-name /urbanmove/prod/ecs/api \
  --from 0 --to $(date +%s000) \
  --destination urbanmove-prod-kafka-logs-906615255564 \
  --destination-prefix logs-export
```

---

## CI/CD Pipeline (Recommended)

For automated deployments, add a GitHub Actions or GitLab CI pipeline:

### GitHub Actions Example (`.github/workflows/deploy.yml`)

```yaml
name: Deploy to ECS

on:
  push:
    branches: [main]

env:
  AWS_REGION: us-east-1
  ECR_REGISTRY: 906615255564.dkr.ecr.us-east-1.amazonaws.com
  ECR_REPO_PREFIX: urbanmove-prod

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Configure AWS credentials
        uses: aws-actions/configure-aws-credentials@v4
        with:
          aws-access-key-id: ${{ secrets.AWS_ACCESS_KEY_ID }}
          aws-secret-access-key: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
          aws-region: ${{ env.AWS_REGION }}

      - name: Login to ECR
        uses: aws-actions/amazon-ecr-login@v2

      - name: Build and push API image
        run: |
          docker build -t $ECR_REGISTRY/$ECR_REPO_PREFIX/api:${{ github.sha }} ./api
          docker tag  $ECR_REGISTRY/$ECR_REPO_PREFIX/api:${{ github.sha }} \
                      $ECR_REGISTRY/$ECR_REPO_PREFIX/api:latest
          docker push $ECR_REGISTRY/$ECR_REPO_PREFIX/api:${{ github.sha }}
          docker push $ECR_REGISTRY/$ECR_REPO_PREFIX/api:latest

      - name: Deploy to ECS
        run: |
          aws ecs update-service \
            --cluster urbanmove-prod-cluster \
            --service urbanmove-prod-api \
            --force-new-deployment \
            --region $AWS_REGION

      - name: Wait for deployment
        run: |
          aws ecs wait services-stable \
            --cluster urbanmove-prod-cluster \
            --services urbanmove-prod-api \
            --region $AWS_REGION
```

### Tagging Strategy

Use immutable image tags (commit SHA) alongside `latest`:

```bash
IMAGE_TAG=$ECR/$SERVICE:$(git rev-parse --short HEAD)
docker build -t $IMAGE_TAG -t $ECR/$SERVICE:latest ./$SERVICE
docker push $IMAGE_TAG
docker push $ECR/$SERVICE:latest
```

This ensures you can roll back to any previous commit by updating the task definition to use the SHA tag.

### Rollback Procedure

```bash
# Find previous image digest or tag in ECR
aws ecr list-images \
  --repository-name urbanmove-prod/api \
  --region us-east-1

# Update task definition to use previous image tag
# (edit the imageUri in the task definition JSON, register new revision, update service)
TASK_DEF=$(aws ecs describe-task-definition \
  --task-definition urbanmove-prod-api \
  --query taskDefinition --output json)

# Change imageUri to previous tag, then:
aws ecs register-task-definition --cli-input-json "$TASK_DEF"
aws ecs update-service \
  --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-api \
  --task-definition urbanmove-prod-api:PREVIOUS_REVISION
```
