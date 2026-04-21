# Monitoring & Observability

> [← API Reference](07-api-reference.md) | [Troubleshooting →](09-troubleshooting.md)

---

## Table of Contents

- [Overview](#overview)
- [CloudWatch Log Groups](#cloudwatch-log-groups)
- [CloudWatch Dashboard](#cloudwatch-dashboard)
- [CloudWatch Alarms](#cloudwatch-alarms)
- [SNS Alert Notifications](#sns-alert-notifications)
- [Key Metrics Reference](#key-metrics-reference)
- [Local Observability (Prometheus + Grafana)](#local-observability-prometheus--grafana)
- [Operational Runbooks](#operational-runbooks)

---

## Overview

UrbanMove uses a **three-tier observability approach**:

| Tier | Tool | Purpose |
|---|---|---|
| Logs | CloudWatch Logs | Container stdout/stderr, structured application logs |
| Metrics | CloudWatch Metrics | CPU, memory, RDS, Redis, ALB metrics (AWS-native) |
| Alerting | CloudWatch Alarms + SNS | Threshold-based notifications via email/Slack |

For local development, **Prometheus + Grafana** provide equivalent metrics and dashboards.

```
ECS Task stdout
      │
      ▼
awslogs driver
      │
      ▼
CloudWatch Log Group (/urbanmove/prod/ecs/{service})
      │
      ├──▶ Log Insights (ad-hoc queries)
      └──▶ Metric Filters (turn log patterns into metrics)

AWS Service Metrics (CPU, RDS connections, etc.)
      │
      ▼
CloudWatch Metrics Namespace
      │
      ├──▶ Dashboard (urbanmove-prod-overview)
      └──▶ Alarms (18 rules) ──▶ SNS ──▶ Email / Slack
```

---

## CloudWatch Log Groups

Each service writes logs to its own log group with **14-day retention**:

| Log Group | Service | Log Format |
|---|---|---|
| `/urbanmove/prod/ecs/api` | FastAPI | Uvicorn access log + app logs |
| `/urbanmove/prod/ecs/simulator` | Vehicle simulator | Python logging, one line per batch |
| `/urbanmove/prod/ecs/alerts-processor` | Alerts processor | INFO/WARNING per event |
| `/urbanmove/prod/ecs/kafka-connect` | Kafka Connect | Java log4j format |
| `/urbanmove/prod/ecs/flink-jm` | Flink JobManager | Java log4j format |
| `/urbanmove/prod/ecs/flink-tm` | Flink TaskManager | Java log4j format |
| `/urbanmove/prod/kafka` | Kafka broker | KRaft startup + `[kafka-start]` lines |
| `/urbanmove/prod/redis` | Redis (slow log) | Slow query entries |

### Viewing Logs

**AWS Console:** CloudWatch → Log Groups → select group → select stream

**AWS CLI:**

```bash
# Get latest log stream for a service
aws logs describe-log-streams \
  --log-group-name /urbanmove/prod/ecs/alerts-processor \
  --order-by LastEventTime --descending --max-items 1 \
  --region us-east-1 \
  --query "logStreams[0].logStreamName" --output text

# Read the stream (replace STREAM_NAME)
aws logs get-log-events \
  --log-group-name /urbanmove/prod/ecs/alerts-processor \
  --log-stream-name "alerts-processor/alerts-processor/TASK_ID" \
  --limit 50 \
  --region us-east-1 \
  --query "events[*].message" --output text

# Live tail (requires AWS CLI v2)
aws logs tail /urbanmove/prod/ecs/alerts-processor --follow --region us-east-1
```

### CloudWatch Log Insights Queries

```sql
-- Find all ERROR logs across all services in last hour
fields @timestamp, @log, @message
| filter @message like /ERROR|Exception|Traceback/
| sort @timestamp desc
| limit 50

-- Count alerts generated per hour
fields @timestamp, @message
| filter @log like /alerts-processor/
| filter @message like /Creating alert/
| stats count() by bin(1h)

-- Kafka consumer lag warnings
fields @timestamp, @message
| filter @log like /alerts-processor/
| filter @message like /DNS lookup failed|coordinator|ERROR/
| sort @timestamp desc

-- API request latency distribution
fields @timestamp, @message
| filter @log like /ecs\/api/
| parse @message '"GET * HTTP" * *' as path, status, duration
| stats avg(duration), p95(duration), p99(duration) by path
```

---

## CloudWatch Dashboard

**Dashboard Name:** `urbanmove-prod-overview`
**URL:** `https://us-east-1.console.aws.amazon.com/cloudwatch/home#dashboards:name=urbanmove-prod-overview`

The dashboard contains widgets organized into sections:

### Section 1 — ECS Service Health

| Widget | Metric | Alarm Threshold |
|---|---|---|
| API CPU % | `ECS/CPUUtilization` service=api | > 80% |
| API Memory % | `ECS/MemoryUtilization` service=api | > 85% |
| Simulator CPU % | `ECS/CPUUtilization` service=simulator | > 80% |
| Alerts-processor CPU % | `ECS/CPUUtilization` service=alerts-processor | > 80% |
| Kafka CPU % | `ECS/CPUUtilization` service=kafka | > 80% |

### Section 2 — Application Load Balancer

| Widget | Metric | Alarm Threshold |
|---|---|---|
| Request Count | `ApplicationELB/RequestCount` | — |
| HTTP 5xx Errors | `ApplicationELB/HTTPCode_Target_5XX_Count` | > 10/5min |
| Target Response Time (p95) | `ApplicationELB/TargetResponseTime` | > 2s |
| Healthy Host Count | `ApplicationELB/HealthyHostCount` | < 1 |

### Section 3 — PostgreSQL (RDS)

| Widget | Metric | Alarm Threshold |
|---|---|---|
| DB Connections | `RDS/DatabaseConnections` | > 80 |
| CPU Utilization | `RDS/CPUUtilization` | > 80% |
| Free Storage Space | `RDS/FreeStorageSpace` | < 2 GB |
| Read IOPS | `RDS/ReadIOPS` | — |
| Write IOPS | `RDS/WriteIOPS` | — |

### Section 4 — Redis (ElastiCache)

| Widget | Metric | Alarm Threshold |
|---|---|---|
| Cache Hits | `ElastiCache/CacheHits` | — |
| Cache Misses | `ElastiCache/CacheMisses` | — |
| Current Connections | `ElastiCache/CurrConnections` | > 100 |
| Engine CPU | `ElastiCache/EngineCPUUtilization` | > 80% |
| Memory Usage | `ElastiCache/DatabaseMemoryUsagePercentage` | > 85% |

---

## CloudWatch Alarms

18 alarms are configured in `monitoring.tf`. All trigger notifications to the SNS topic `urbanmove-prod-alerts`.

### ECS Alarms

| Alarm Name | Metric | Threshold | Period |
|---|---|---|---|
| `api-cpu-high` | ECS CPU — api service | > 80% | 5 min |
| `api-memory-high` | ECS Memory — api service | > 85% | 5 min |
| `simulator-cpu-high` | ECS CPU — simulator | > 80% | 5 min |
| `processor-cpu-high` | ECS CPU — alerts-processor | > 80% | 5 min |
| `kafka-cpu-high` | ECS CPU — kafka | > 80% | 5 min |

### ALB Alarms

| Alarm Name | Metric | Threshold | Period |
|---|---|---|---|
| `alb-5xx-errors` | HTTP 5XX count | > 10 | 5 min |
| `alb-response-time-high` | p95 latency | > 2 seconds | 5 min |
| `alb-unhealthy-hosts` | Healthy host count | < 1 | 1 min |

### RDS Alarms

| Alarm Name | Metric | Threshold | Period |
|---|---|---|---|
| `rds-cpu-high` | RDS CPU | > 80% | 5 min |
| `rds-connections-high` | RDS connections | > 80 | 5 min |
| `rds-storage-low` | RDS free storage | < 2 GB | 5 min |
| `rds-read-iops-high` | RDS read IOPS | > 1000 | 5 min |

### Redis Alarms

| Alarm Name | Metric | Threshold | Period |
|---|---|---|---|
| `redis-cpu-high` | ElastiCache CPU | > 80% | 5 min |
| `redis-connections-high` | Redis connections | > 100 | 5 min |
| `redis-memory-high` | Redis memory % | > 85% | 5 min |
| `redis-evictions` | Evicted keys | > 100/min | 1 min |

### ECS Task Failure Alarms

| Alarm Name | Metric | Threshold | Period |
|---|---|---|---|
| `ecs-task-stopped` | ECS stopped task count | > 0 | 1 min |

### Current Alarm State

```bash
# Check all alarms
aws cloudwatch describe-alarms \
  --alarm-name-prefix "urbanmove-prod" \
  --region us-east-1 \
  --query "MetricAlarms[*].{name:AlarmName,state:StateValue,reason:StateReason}" \
  --output table
```

All 18 alarms are currently in `OK` state (no thresholds breached).

---

## SNS Alert Notifications

**Topic ARN:** `arn:aws:sns:us-east-1:906615255564:urbanmove-prod-alerts`

### Subscribe for Email Notifications

```bash
# Subscribe your email
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:906615255564:urbanmove-prod-alerts \
  --protocol email \
  --notification-endpoint your@email.com \
  --region us-east-1

# Confirm subscription from the email you receive
```

### Subscribe for Slack Notifications (via AWS Chatbot)

1. In AWS Console → AWS Chatbot → Slack workspace
2. Create a channel configuration pointing to your Slack channel
3. Set SNS topic to `urbanmove-prod-alerts`
4. Chatbot will post alarm state changes to Slack

### Alarm Notification Format

```
ALARM: "urbanmove-prod-api-cpu-high" in US East (N. Virginia)
State is now: ALARM

Reason for state change:
Threshold Crossed: 1 datapoint [82.5 (21/04/26 09:00:00)] was greater than the threshold (80.0).

Monitor URL:
https://console.aws.amazon.com/cloudwatch/...
```

---

## Key Metrics Reference

### How to Query Metrics via CLI

```bash
# ECS CPU for API service (last 1 hour, 5-minute intervals)
aws cloudwatch get-metric-statistics \
  --namespace AWS/ECS \
  --metric-name CPUUtilization \
  --dimensions Name=ClusterName,Value=urbanmove-prod-cluster \
               Name=ServiceName,Value=urbanmove-prod-api \
  --start-time $(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --period 300 \
  --statistics Average \
  --region us-east-1

# RDS free storage
aws cloudwatch get-metric-statistics \
  --namespace AWS/RDS \
  --metric-name FreeStorageSpace \
  --dimensions Name=DBInstanceIdentifier,Value=urbanmove-prod-postgres \
  --start-time $(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --period 300 \
  --statistics Average \
  --region us-east-1

# Redis cache hit rate
aws cloudwatch get-metric-statistics \
  --namespace AWS/ElastiCache \
  --metric-name CacheHitRate \
  --dimensions Name=ReplicationGroupId,Value=urbanmove-prod-redis \
  --start-time $(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --period 300 \
  --statistics Average \
  --region us-east-1
```

---

## Local Observability (Prometheus + Grafana)

For local development, the docker-compose stack includes Prometheus and Grafana.

### Prometheus (`config/prometheus/prometheus.yml`)

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'api'
    static_configs:
      - targets: ['api:8000']
    metrics_path: /metrics

  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:9308']  # JMX exporter sidecar

  - job_name: 'postgres'
    static_configs:
      - targets: ['postgres-exporter:9187']
```

### Grafana Dashboards (`config/grafana/provisioning/dashboards/`)

Pre-provisioned dashboards:
- **UrbanMove Fleet** — vehicle count, alert rate, event throughput
- **Kafka Metrics** — consumer lag, partition offsets, throughput
- **PostgreSQL** — connections, query duration, table sizes
- **Redis** — hit rate, memory usage, connected clients

Access: http://localhost:3000 (admin/admin)

---

## Operational Runbooks

### Runbook: API Response Time Degrading

```
Symptom: alb-response-time-high alarm triggers
         p95 > 2 seconds

1. Check ALB healthy targets:
   aws elbv2 describe-target-health \
     --target-group-arn <TG_ARN> --region us-east-1

2. Check API container logs for slow queries:
   aws logs tail /urbanmove/prod/ecs/api --follow

3. Check RDS CPU and connections:
   aws cloudwatch get-metric-statistics \
     --namespace AWS/RDS --metric-name CPUUtilization ...

4. Check for long-running queries in PostgreSQL:
   SELECT pid, now()-query_start AS duration, query
   FROM pg_stat_activity
   WHERE state = 'active' AND now()-query_start > interval '1 second'
   ORDER BY duration DESC;

5. If RDS at capacity → scale up instance class via terraform.tfvars
6. If API CPU at capacity → increase desired count or CPU allocation
```

### Runbook: Live Fleet Cache Empty

```
Symptom: /fleet/live returns count:0
         stats/overview live_cache_size = 0

1. Check alerts-processor is running:
   aws ecs describe-services \
     --cluster urbanmove-prod-cluster \
     --services urbanmove-prod-alerts-processor \
     --query "services[0].runningCount"

2. Check alerts-processor logs for Kafka errors:
   aws logs tail /urbanmove/prod/ecs/alerts-processor --follow

3. Check Kafka broker is healthy:
   aws ecs describe-services \
     --cluster urbanmove-prod-cluster \
     --services urbanmove-prod-kafka \
     --query "services[0].runningCount"

4. If Kafka restarted → check it advertises kafka:9092:
   aws logs get-log-events \
     --log-group-name /urbanmove/prod/kafka \
     --log-stream-name <latest_stream> \
     --query "events[0].message"
   # Must contain: advertised.listeners: PLAINTEXT://kafka:9092

5. If advertised listeners wrong → rebuild kafka-broker image (see Troubleshooting)

6. After Kafka fix → force redeploy alerts-processor:
   aws ecs update-service \
     --cluster urbanmove-prod-cluster \
     --service urbanmove-prod-alerts-processor \
     --force-new-deployment --region us-east-1
```

### Runbook: PostgreSQL Storage Running Low

```
Symptom: rds-storage-low alarm (< 2 GB free)
         Current: 20 GB allocated, auto-scales to 100 GB

1. Check current storage usage:
   aws cloudwatch get-metric-statistics \
     --namespace AWS/RDS --metric-name FreeStorageSpace ...

2. Check table sizes in PostgreSQL:
   SELECT relname AS table,
          pg_size_pretty(pg_total_relation_size(oid)) AS size
   FROM pg_class
   WHERE relkind = 'r'
   ORDER BY pg_total_relation_size(oid) DESC;

3. vehicle_events will be the largest table.
   Archive old data:
   DELETE FROM vehicle_events
   WHERE timestamp < NOW() - INTERVAL '7 days';
   VACUUM ANALYZE vehicle_events;

4. If max_allocated_storage (100 GB) is approaching:
   Update terraform.tfvars → db_max_allocated_storage = 500
   terraform apply -target=aws_db_instance.postgres

5. Long-term: enable automated archival via:
   - pg_partman (partition by day, drop old partitions)
   - AWS Data Migration Service to S3/Athena
```
