# Troubleshooting Guide

> [← Monitoring](08-monitoring.md) | [Code Walkthrough →](10-code-walkthrough.md)

---

## Table of Contents

- [Diagnostic Quick Reference](#diagnostic-quick-reference)
- [Issue: `/fleet/live` returns `count: 0`](#issue-fleetlive-returns-count-0)
- [Issue: Kafka task crashes on startup](#issue-kafka-task-crashes-on-startup)
- [Issue: `no such file or directory` on startup script](#issue-no-such-file-or-directory-on-startup-script)
- [Issue: alerts-processor DNS lookup failed](#issue-alerts-processor-dns-lookup-failed)
- [Issue: Kafka Connect crash loop — `cleanup.policy=delete` on `_connect-offsets`](#issue-kafka-connect-crash-loop--cleanuppolicydelete-on-_connect-offsets)
- [Issue: Kafka topic not created on broker restart — race condition](#issue-kafka-topic-not-created-on-broker-restart--race-condition)
- [Issue: Kafka Connect connector in FAILED state](#issue-kafka-connect-connector-in-failed-state)
- [Issue: Simulator crash — `KafkaTimeoutError` for `urbanmove.traffic.events`](#issue-simulator-crash--kafkatimeouterror-for-urbanmovetrafficevents)
- [Issue: `total_snapshots: 0` — congestion connector reads wrong topic](#issue-total_snapshots-0--congestion-connector-reads-wrong-topic)
- [Issue: API returns 502 Bad Gateway](#issue-api-returns-502-bad-gateway)
- [Issue: PostgreSQL connection refused](#issue-postgresql-connection-refused)
- [Issue: ECS task stuck in PENDING](#issue-ecs-task-stuck-in-pending)
- [Issue: ECR image pull fails](#issue-ecr-image-pull-fails)
- [Issue: Terraform apply fails](#issue-terraform-apply-fails)
- [Diagnostic Command Cheatsheet](#diagnostic-command-cheatsheet)

---

## Diagnostic Quick Reference

```
Service not working?
       │
       ├─ Is the ECS task running?
       │    aws ecs describe-services ... --query "services[0].runningCount"
       │
       ├─ Any recent task stops?
       │    aws ecs describe-services ... --query "services[0].events[:5]"
       │
       ├─ What do the logs say?
       │    aws logs tail /urbanmove/prod/ecs/{service} --follow
       │
       └─ Is the dependency healthy?
            (Kafka running? RDS available? Redis responding?)
```

---

## Issue: `/fleet/live` returns `count: 0`

### Symptoms
- `GET /fleet/live` → `{"count": 0, "vehicles": []}`
- `GET /stats/overview` → `live_cache_size: 0`
- `/alerts/recent` may also return empty

### Root Cause Analysis

The `fleet:live:*` keys in Redis are written exclusively by `alerts-processor`. If they're empty, one of these is broken:

1. **Simulator** is not producing to Kafka
2. **Kafka** is not accepting messages
3. **alerts-processor** is not consuming from Kafka or not writing to Redis

### Diagnosis Steps

```bash
# Step 1: Check alerts-processor is running
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-alerts-processor \
  --region us-east-1 \
  --query "services[0].{running:runningCount,desired:desiredCount}"

# Step 2: Check alerts-processor logs for errors
aws logs describe-log-streams \
  --log-group-name /urbanmove/prod/ecs/alerts-processor \
  --order-by LastEventTime --descending --max-items 1 \
  --region us-east-1 \
  --query "logStreams[0].logStreamName" --output text
# Use that stream name:
aws logs get-log-events \
  --log-group-name /urbanmove/prod/ecs/alerts-processor \
  --log-stream-name "alerts-processor/alerts-processor/TASK_ID" \
  --limit 30 --region us-east-1 \
  --query "events[*].message" --output text

# Step 3: Check Kafka broker logs (look for advertised listeners)
aws logs describe-log-streams \
  --log-group-name /urbanmove/prod/kafka \
  --order-by LastEventTime --descending --max-items 1 \
  --region us-east-1 \
  --query "logStreams[0].logStreamName" --output text
aws logs get-log-events \
  --log-group-name /urbanmove/prod/kafka \
  --log-stream-name "kafka/kafka/TASK_ID" \
  --start-from-head --limit 5 --region us-east-1 \
  --query "events[*].message" --output text
```

### Fix A: alerts-processor not running → force redeploy

```bash
aws ecs update-service \
  --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-alerts-processor \
  --force-new-deployment --region us-east-1
```

### Fix B: Kafka advertising wrong hostname (root cause of original bug)

**Symptom in logs:**
```
DNS lookup failed for kafka.urbanmove-prod.local:9092
Group coordinator host='kafka.urbanmove-prod.local'
```

**Fix:**
1. Verify `kafka-broker/kafka-start.sh` line ~34 reads:
   `ADVERTISED="PLAINTEXT://kafka:9092"`
2. Rebuild and push the image
3. Force redeploy Kafka, then all consumers

```bash
# Rebuild
docker build -t 906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/kafka-broker:latest ./kafka-broker
docker push 906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/kafka-broker:latest

# Redeploy Kafka
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka --force-new-deployment --region us-east-1

# Wait ~2 minutes, then redeploy consumers
for SVC in urbanmove-prod-simulator urbanmove-prod-alerts-processor urbanmove-prod-kafka-connect; do
  aws ecs update-service --cluster urbanmove-prod-cluster \
    --service $SVC --force-new-deployment --region us-east-1
done
```

---

## Issue: Kafka task crashes on startup

### Symptoms
- `urbanmove-prod-kafka` service shows `runningCount: 0`
- Events show repeated task starts and stops
- Logs show only one line or nothing

### Diagnosis

```bash
# Find the stopped task ID from service events
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-kafka --region us-east-1 \
  --query "services[0].events[:3]" --output json

# Check why the task stopped
aws ecs describe-tasks \
  --cluster urbanmove-prod-cluster \
  --tasks TASK_ID --region us-east-1 \
  --query "tasks[0].{status:lastStatus,reason:stoppedReason,containers:containers[*].{name:name,exitCode:exitCode,reason:reason}}"
```

### Common Crash Causes

| Symptom | Cause | Fix |
|---|---|---|
| `exec /usr/local/bin/kafka-start.sh: no such file or directory` | CRLF line endings on Windows | Add `RUN sed -i 's/\r//' ...` to Dockerfile |
| `OOMKilled` in container reason | Not enough memory | Increase `kafka_memory` to 4096 in `terraform.tfvars` |
| `essential container exited` with exit code 1 | Script error | Check CloudWatch logs for the script error |
| `CannotPullContainerError` | ECR auth or network issue | Check NAT Gateway and ECR endpoint |

---

## Issue: `no such file or directory` on startup script

### Root Cause

This error occurs when a shell script has Windows CRLF (`\r\n`) line endings. The Linux kernel reads `#!/bin/bash\r` as the interpreter path, which doesn't exist.

**Error in logs:**
```
exec /usr/local/bin/kafka-start.sh: no such file or directory
```

### Fix

The `kafka-broker/Dockerfile` already contains the fix:

```dockerfile
RUN sed -i 's/\r//' /usr/local/bin/kafka-start.sh && chmod +x /usr/local/bin/kafka-start.sh
```

If you edited `kafka-start.sh` on Windows and pushed a new image without this line, add it to the Dockerfile and rebuild:

```bash
docker build --no-cache -t .../kafka-broker:latest ./kafka-broker
docker push .../kafka-broker:latest
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka --force-new-deployment --region us-east-1
```

### Prevention

Configure Git to preserve line endings:

```bash
# .gitattributes
*.sh text eol=lf
```

Or configure your editor (VS Code: bottom-right status bar → "CRLF" → click → select "LF").

---

## Issue: alerts-processor DNS lookup failed

### Full Error

```
[INFO] Connected to Kafka at kafka:9092
[INFO] Group coordinator for urbanmove-alerts-processor is
       BrokerMetadata(nodeId='coordinator-1', host='kafka.urbanmove-prod.local', port=9092)
[WARNING] DNS lookup failed for kafka.urbanmove-prod.local:9092,
          [Errno -2] Name or service not known
```

### Explanation

This is a two-phase Kafka connection:

1. **Bootstrap:** client connects to `kafka:9092` (ECS Service Connect DNS — works)
2. **Metadata redirect:** broker tells the client "reconnect to `kafka.urbanmove-prod.local:9092`" (old Cloud Map DNS — broken)

The old hostname no longer exists because the architecture moved from Cloud Map to ECS Service Connect.

### Fix

The `advertised.listeners` in Kafka's `server.properties` must match a hostname all clients can resolve. It must be `kafka:9092` (ECS Service Connect alias).

Verify in Kafka logs:
```bash
aws logs get-log-events \
  --log-group-name /urbanmove/prod/kafka \
  --log-stream-name "kafka/kafka/LATEST_TASK_ID" \
  --start-from-head --limit 2 \
  --query "events[*].message" --output text
```

Expected first line:
```
[kafka-start] Container IP: 10.0.20.x, advertised.listeners: PLAINTEXT://kafka:9092
```

If it shows a different hostname, rebuild the Kafka image as described above.

---

## Issue: Kafka Connect crash loop — `cleanup.policy=delete` on `_connect-offsets`

### Symptoms

- `urbanmove-prod-kafka-connect` repeatedly starts and stops (crash loop)
- Kafka Connect logs contain:
  ```
  ConfigException: Topic '_connect-offsets' supplied via the 'offset.storage.topic'
  property is required to have 'cleanup.policy=compact'
  ```
- `total_events` stops growing; `active_vehicles` drops to 0

### Root Cause

Kafka Connect **requires** `_connect-offsets`, `_connect-configs`, and `_connect-status` to have `cleanup.policy=compact`. If `auto.create.topics.enable=true` is set in the Kafka broker, Kafka may auto-create `_connect-offsets` with the default `cleanup.policy=delete` before `kafka-start.sh` has a chance to create it with the correct policy. Kafka Connect then refuses to start.

**Timeline of failure:**
1. Kafka task starts with `auto.create.topics.enable=true`
2. Kafka Connect bootstraps before `kafka-start.sh` finishes creating topics
3. Kafka auto-creates `_connect-offsets` with `cleanup.policy=delete`
4. `kafka-start.sh` tries `--create --if-not-exists` but skips the already-existing topic
5. Kafka Connect starts, reads the topic config, throws `ConfigException`, exits

### Fix

**Step 1 — Check current `KAFKA_AUTO_CREATE_TOPICS` env in the task definition:**

```bash
aws ecs describe-task-definition \
  --task-definition urbanmove-prod-kafka \
  --region us-east-1 \
  --query "taskDefinition.containerDefinitions[0].environment[?name=='KAFKA_AUTO_CREATE_TOPICS']"
```

Expected: `"value": "false"`

**Step 2 — If it is `true`, register a new task definition revision with `false`:**

```bash
# Get current task def JSON
aws ecs describe-task-definition --task-definition urbanmove-prod-kafka \
  --region us-east-1 --query taskDefinition > kafka-td.json

# Edit kafka-td.json: change KAFKA_AUTO_CREATE_TOPICS value to "false"
# Remove fields not accepted by register-task-definition (taskDefinitionArn,
# revision, status, requiresAttributes, compatibilities, registeredAt, registeredBy)

aws ecs register-task-definition --cli-input-json file://kafka-td.json \
  --region us-east-1

# Update service to new revision
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka \
  --task-definition urbanmove-prod-kafka:NEW_REVISION \
  --force-new-deployment --region us-east-1
```

**Step 3 — Wait ~2 minutes for Kafka to start and create compact topics, then:**

```bash
# Force restart kafka-connect so it sees the correct topic config
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka-connect \
  --force-new-deployment --region us-east-1
```

### Prevention

- Always set `KAFKA_AUTO_CREATE_TOPICS=false` in the Kafka task definition
- Terraform `msk.tf` defines this; ensure it is not overridden manually
- The `kafka-start.sh` explicitly creates all required topics with the correct cleanup policy

---

## Issue: Kafka topic not created on broker restart — race condition

### Symptoms

- Simulator exits with `KafkaTimeoutError: Failed to update metadata after 60.0 secs`
- Kafka Connect logs flood with `UNKNOWN_TOPIC_OR_PARTITION` for `urbanmove.vehicle.telemetry`
- Kafka broker log shows `[kafka-start] Creating: urbanmove.vehicle.telemetry` but **no** subsequent `Created topic urbanmove.vehicle.telemetry.` broker message

### Root Cause

`kafka-start.sh` uses a readiness check (`kafka-topics.sh --list`) to detect when the broker is accepting connections, then immediately runs `kafka-topics.sh --create` for each topic. However, the KRaft controller epoch transition completes slightly **after** the listener socket opens. The very first `--create` command lands in a brief window where the broker rejects it silently (the `|| true` swallows the error).

**Evidence in Kafka logs:**

```
[kafka-start] Broker is ready
[kafka-start]  Creating: urbanmove.vehicle.telemetry (partitions=3, replication=1)
# ← no "Created topic urbanmove.vehicle.telemetry." here
[kafka-start]  Creating: urbanmove.alerts (partitions=3, replication=1)
Created topic urbanmove.alerts.   # ← second topic succeeds
```

The first topic in the list is dropped; all subsequent topics are created successfully.

### Fix Applied (kafka-start.sh v2)

The `kafka-start.sh` script now includes:

1. **5-second stabilisation sleep** after the readiness check passes:
   ```bash
   echo "[kafka-start] Broker is ready"
   sleep 5  # allow KRaft controller epoch to stabilise
   ```

2. **Per-topic retry loop** (`create_topic()` function, up to 5 retries with 3s backoff):
   ```bash
   create_topic() {
     local MAX_RETRIES=5 ATTEMPT=0
     until kafka-topics.sh --create --if-not-exists ...; do
       ATTEMPT=$((ATTEMPT+1))
       [ $ATTEMPT -ge $MAX_RETRIES ] && return 1
       sleep 3
     done
   }
   ```

### Recovery After Hitting This Bug

If Kafka is already running with the missing topic, the fastest recovery is to force-restart Kafka (which reformats storage and re-runs `kafka-start.sh`). Then force-restart all consumers:

```bash
# 1. Rebuild + push updated kafka-start.sh image
docker build -t 906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/kafka-broker:latest ./kafka-broker
docker push 906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/kafka-broker:latest

# 2. Force-restart Kafka
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service urbanmove-prod-kafka --force-new-deployment --region us-east-1

# 3. Wait ~3 minutes for Kafka to be ready, then restart consumers
sleep 180
for SVC in urbanmove-prod-simulator urbanmove-prod-alerts-processor urbanmove-prod-kafka-connect; do
  aws ecs update-service --cluster urbanmove-prod-cluster \
    --service $SVC --force-new-deployment --region us-east-1
done
```

---

## Issue: Simulator crash — `KafkaTimeoutError` for `urbanmove.traffic.events`

### Symptoms

- Simulator container exits/restarts repeatedly
- Logs: `KafkaTimeoutError: Failed to update metadata after 60.0 secs`
- `live_cache_size: 0` (no Redis updates from alerts-processor)
- `total_events` counter stuck (no new vehicle_events)

### Root Cause

The simulator publishes to **two** Kafka topics:
1. `urbanmove.vehicle.telemetry` — every tick
2. `urbanmove.traffic.events` — every 5th tick (congestion snapshot)

With `KAFKA_AUTO_CREATE_TOPICS=false`, if `urbanmove.traffic.events` does not exist on the broker, Kafka responds to the producer's metadata request with `UNKNOWN_TOPIC_OR_PARTITION`. After ~60 seconds of failing metadata refreshes, the KafkaProducer raises `KafkaTimeoutError` and the container crashes.

```
simulator.send(TRAFFIC_TOPIC)  ← topic doesn't exist
                               ← Kafka returns UNKNOWN_TOPIC
                               ← producer retries metadata for 60s
                               ← KafkaTimeoutError → container crash
```

### Fix

Add `urbanmove.traffic.events:3:1` to the `KAFKA_CREATE_TOPICS` env var in the Kafka ECS task definition (`aws/terraform/msk.tf`):

```
urbanmove.vehicle.telemetry:3:1,urbanmove.alerts:3:1,urbanmove.traffic.events:3:1,urbanmove.congestion:3:1,_connect-configs:1:1,_connect-offsets:25:1,_connect-status:5:1
```

Register a new Kafka task definition revision and redeploy the Kafka service. After Kafka restarts and creates all 7 topics, force-redeploy the simulator.

### Verification

```bash
# After Kafka restarts, check that all 7 topics exist
aws logs tail /urbanmove/prod/kafka --follow | grep "verified OK"
# Should see: urbanmove.traffic.events verified OK

# Then check simulator running
aws ecs describe-services --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-simulator \
  --query "services[0].runningCount"
# Expected: 1
```

---

## Issue: `total_snapshots: 0` — congestion connector reads wrong topic

### Symptoms

- `GET /stats/overview` → `total_snapshots: 0`
- `GET /congestion/hotspots` → empty array, even after hours of data flowing
- `congestion_snapshots` table in PostgreSQL is always empty

### Root Cause (complete picture)

The data flow for `congestion_snapshots` is:

```
Simulator → urbanmove.traffic.events → jdbc-sink-congestion → congestion_snapshots
```

The `congestion_snapshots` table expects fields: `segment_id, timestamp, congestion_score, average_speed_kmh, vehicle_count, incident_detected` — which match exactly what the simulator publishes to `urbanmove.traffic.events`.

The `jdbc-sink-congestion` connector in `docker-entrypoint.sh` was incorrectly set to read from `urbanmove.congestion` (the Flink analytics stream). Flink's output has different fields (`window_start/end, avg_speed_kmh, vehicle_count`) and is missing the `timestamp` column which is `NOT NULL` — causing every insert to fail silently.

Additionally, the Flink SQL source table was reading top-level JSON fields, but the simulator wraps all messages in a Kafka Connect schema envelope `{"schema":{...},"payload":{...}}`. Flink was getting `NULL` for every field and filtering all rows via `WHERE road_segment_id IS NOT NULL`.

### Fix

**1. Fix connector topic** (`config/kafka-connect/docker-entrypoint.sh`):
```bash
# jdbc-sink-congestion must read from urbanmove.traffic.events (NOT urbanmove.congestion)
"topics": "urbanmove.traffic.events",
```

**2. Fix Flink SQL JSON unwrapping** (`flink-jobs/segment_aggregation.sql`):
```sql
-- Define source table with ROW type to unwrap the schema envelope
CREATE TABLE telemetry_raw (
    payload ROW<
        vehicle_id      STRING,
        road_segment_id STRING,
        speed_kmh       DOUBLE,
        ...
    >,
    proc_time AS PROCTIME()
) WITH (...);

-- Access nested fields with payload.field_name
INSERT INTO segment_aggregates
SELECT ..., payload.road_segment_id AS segment_id, AVG(payload.speed_kmh) ...
FROM TABLE(TUMBLE(TABLE telemetry_raw, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
WHERE payload.road_segment_id IS NOT NULL
GROUP BY window_start, window_end, payload.road_segment_id;
```

**Architecture note**: `urbanmove.congestion` (Flink output) and `urbanmove.traffic.events` (simulator output) serve different purposes:
- `urbanmove.traffic.events` → raw per-vehicle congestion events → `congestion_snapshots` table
- `urbanmove.congestion` → Flink 1-minute window aggregates per segment → real-time analytics stream

After fixing, rebuild kafka-connect and flink images, push to ECR, and redeploy both services.

### Also Check: `urbanmove.traffic.events` topic must exist

With `KAFKA_AUTO_CREATE_TOPICS=false`, this topic must be explicitly created. See the issue above.

---

## Issue: Kafka Connect connector in FAILED state

### Symptoms

- `/congestion/hotspots` always empty
- `vehicle_events` row count not growing
- Kafka Connect logs show JDBC errors

### Diagnosis

```bash
# Check connector status (from within the VPC or via ECS exec)
# Option 1: ECS exec
aws ecs execute-command \
  --cluster urbanmove-prod-cluster \
  --task KAFKA_CONNECT_TASK_ID \
  --container kafka-connect \
  --interactive \
  --command "/bin/bash"

# Inside the container:
curl http://localhost:8083/connectors/jdbc-sink-vehicle-events/status

# Option 2: Check logs
aws logs tail /urbanmove/prod/ecs/kafka-connect --follow
```

### Common Connector Failures

#### Database connection refused

```
Caused by: org.postgresql.util.PSQLException: Connection refused
```

**Cause:** RDS security group not allowing Kafka Connect's ECS task IP, or wrong DB_HOST.

**Fix:** Verify `DB_HOST` env var matches RDS endpoint. Verify `ecs-sg` is attached to the Kafka Connect task and `rds-sg` allows `ecs-sg` on port 5432.

#### Table does not exist

```
ERROR: relation "vehicle_events" does not exist
```

**Cause:** `init_db.sql` has not run yet (API hasn't started) or ran against wrong database.

**Fix:**
1. Verify API started successfully and ran `init_db.sql`
2. Check PostgreSQL: `\dt` should show all tables
3. Restart API to re-run `init_db.sql`

#### Schema mismatch

```
ERROR: column "engine_temp_c" does not exist
```

**Cause:** Schema changed in `init_db.sql` but Kafka Connect connector was not recreated with the new schema.

**Fix:**
1. Delete the connector: `curl -X DELETE http://kafka-connect:8083/connectors/jdbc-sink-vehicle-events`
2. Re-register: `curl -X POST http://kafka-connect:8083/connectors -d @connector.json`

---

## Issue: API returns 502 Bad Gateway

### Symptoms

- All requests return `502 Bad Gateway` from ALB
- `/health` also returns 502

### Diagnosis

```bash
# Check ALB target health
aws elbv2 describe-target-groups \
  --region us-east-1 \
  --query "TargetGroups[?TargetGroupName=='urbanmove-prod-api-tg'].TargetGroupArn" \
  --output text

# Use that ARN:
aws elbv2 describe-target-health \
  --target-group-arn TARGET_GROUP_ARN \
  --region us-east-1

# Check ECS service status
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-api \
  --region us-east-1 \
  --query "services[0].{running:runningCount,desired:desiredCount,events:events[:3]}"
```

### Common Causes

| Cause | Diagnosis | Fix |
|---|---|---|
| All API tasks stopped | `runningCount: 0` | Check task logs for crash reason, fix and redeploy |
| API task starting up | `pendingCount: 2`, health check failing | Wait 60s for `init_db.sql` to complete |
| PostgreSQL unreachable | API logs: `Connection refused :5432` | Check RDS is available, security groups |
| Port mismatch | Target health: `Request timed out` | Verify task listens on port 8000, TG targets port 8000 |

---

## Issue: PostgreSQL connection refused

### Symptoms

API logs:
```
psycopg2.OperationalError: could not connect to server: Connection refused
        Is the server running on host "..." and accepting TCP/IP connections on port 5432?
```

### Diagnosis

```bash
# Check RDS status
aws rds describe-db-instances \
  --db-instance-identifier urbanmove-prod-postgres \
  --region us-east-1 \
  --query "DBInstances[0].{status:DBInstanceStatus,endpoint:Endpoint.Address}"

# Check security group allows ECS
aws ec2 describe-security-groups \
  --group-names urbanmove-prod-rds-sg \
  --region us-east-1 \
  --query "SecurityGroups[0].IpPermissions"
```

### Fix Steps

1. **RDS not available** → wait, or check RDS Events in console for errors
2. **Security group missing rule** → verify `rds-sg` allows port 5432 from `ecs-sg`
3. **Wrong hostname** → verify `DB_HOST` env var matches RDS endpoint exactly
4. **Wrong password** → check Secrets Manager for the current password

---

## Issue: ECS task stuck in PENDING

### Symptoms

- Service shows `pendingCount: 1` for more than 5 minutes
- No new task appears in running state

### Diagnosis

```bash
# Find the pending task
aws ecs list-tasks \
  --cluster urbanmove-prod-cluster \
  --desired-status RUNNING \
  --region us-east-1

# Check task details
aws ecs describe-tasks \
  --cluster urbanmove-prod-cluster \
  --tasks TASK_ID \
  --region us-east-1 \
  --query "tasks[0].{status:lastStatus,stoppedReason:stoppedReason,attachments:attachments}"
```

### Common Causes

| Cause | Symptom | Fix |
|---|---|---|
| ECR pull error | `CannotPullContainerError` | Check ECR auth, NAT Gateway, image exists |
| No free ENI/IP | `NetworkInterfaceAttachmentFailed` | Subnet exhausted — use larger CIDR or new subnet |
| Secrets Manager error | `ResourceInitializationError: secret not found` | Verify secret ARN in task definition matches actual secret |
| IAM permission denied | `AccessDeniedException` | Check execution role has `secretsmanager:GetSecretValue` |
| Insufficient CPU/memory | Fargate cannot schedule | Reduce `cpu`/`memory` in task definition |

---

## Issue: ECR image pull fails

### Symptoms

ECS task event:
```
(service X) failed to launch a task with (error CannotPullContainerError:
inspect image has been retried 1 time(s) due to
pull access denied for .../urbanmove-prod/api, repository does not exist
or may require 'docker login')
```

### Fix Steps

```bash
# 1. Verify the image exists in ECR
aws ecr describe-images \
  --repository-name urbanmove-prod/api \
  --region us-east-1 \
  --query "imageDetails[*].{tag:imageTags,pushed:imagePushedAt}"

# 2. Verify execution role has ECR permissions
aws iam get-role-policy \
  --role-name urbanmove-prod-ecs-execution-role \
  --policy-name ecr-access

# 3. Verify NAT Gateway is working (ECS needs internet to reach ECR)
# Check NAT Gateway in VPC console — should be in "available" state

# 4. Re-push the image if it doesn't exist
docker push 906615255564.dkr.ecr.us-east-1.amazonaws.com/urbanmove-prod/api:latest
```

---

## Issue: Terraform apply fails

### Common Errors

#### `Error: creating ECS Service: InvalidParameterException: The provided target group ... has target type 'instance'`

**Cause:** Target group was created with `target_type = "instance"` but ECS Fargate requires `target_type = "ip"`.

**Fix:** Destroy and recreate the target group:
```bash
terraform destroy -target=aws_lb_target_group.api
terraform apply -target=aws_lb_target_group.api
terraform apply -target=aws_ecs_service.api
```

#### `Error: Error creating ElastiCache Replication Group: ... already exists`

**Cause:** Previous `terraform destroy` didn't complete, or resource was manually created.

**Fix:**
```bash
# Import the existing resource into Terraform state
terraform import aws_elasticache_replication_group.redis urbanmove-prod-redis
terraform apply
```

#### `Error: timeout - last error: ...RDS instance not available`

**Cause:** RDS takes 5-7 minutes to provision. Terraform timeout exceeded.

**Fix:**
```bash
# Simply re-run apply — Terraform picks up where it left off
terraform apply
```

#### `Error: Your query returned no results. Please change your search criteria`

**Cause:** `data.aws_availability_zones.available` returned nothing — usually an IAM permission issue.

**Fix:** Verify the AWS credentials have `ec2:DescribeAvailabilityZones` permission.

---

## Diagnostic Command Cheatsheet

```bash
# ─── ECS ────────────────────────────────────────────────────────────
# List all services and their counts
aws ecs describe-services \
  --cluster urbanmove-prod-cluster \
  --services urbanmove-prod-kafka urbanmove-prod-api urbanmove-prod-simulator \
             urbanmove-prod-alerts-processor urbanmove-prod-kafka-connect \
             urbanmove-prod-flink-jm urbanmove-prod-flink-tm \
  --region us-east-1 \
  --query "services[*].{name:serviceName,running:runningCount,desired:desiredCount}" \
  --output table

# Force redeploy a service
aws ecs update-service --cluster urbanmove-prod-cluster \
  --service SERVICE_NAME --force-new-deployment --region us-east-1

# Get recent task events
aws ecs describe-services --cluster urbanmove-prod-cluster \
  --services SERVICE_NAME --region us-east-1 \
  --query "services[0].events[:5]" --output json

# ─── LOGS ───────────────────────────────────────────────────────────
# Live tail logs
aws logs tail /urbanmove/prod/ecs/api --follow --region us-east-1
aws logs tail /urbanmove/prod/ecs/alerts-processor --follow --region us-east-1
aws logs tail /urbanmove/prod/kafka --follow --region us-east-1

# ─── API ────────────────────────────────────────────────────────────
ALB="urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com"
curl -s http://$ALB/health | python3 -m json.tool
curl -s http://$ALB/fleet/live | python3 -c "import json,sys; d=json.load(sys.stdin); print(f'Vehicles online: {d[\"count\"]}')"
curl -s http://$ALB/stats/overview | python3 -m json.tool

# ─── RDS ────────────────────────────────────────────────────────────
aws rds describe-db-instances \
  --db-instance-identifier urbanmove-prod-postgres \
  --region us-east-1 \
  --query "DBInstances[0].{status:DBInstanceStatus,storage:AllocatedStorage}"

# ─── REDIS ──────────────────────────────────────────────────────────
aws elasticache describe-replication-groups \
  --replication-group-id urbanmove-prod-redis \
  --region us-east-1 \
  --query "ReplicationGroups[0].Status"

# ─── CLOUDWATCH ALARMS ──────────────────────────────────────────────
aws cloudwatch describe-alarms \
  --alarm-name-prefix urbanmove-prod \
  --region us-east-1 \
  --query "MetricAlarms[*].{name:AlarmName,state:StateValue}" \
  --output table

# ─── ECR ────────────────────────────────────────────────────────────
# List latest image for each repo
for repo in api simulator alerts-processor kafka-connect kafka-broker flink; do
  echo -n "$repo: "
  aws ecr describe-images \
    --repository-name urbanmove-prod/$repo \
    --region us-east-1 \
    --query "sort_by(imageDetails, &imagePushedAt)[-1].imagePushedAt" \
    --output text
done
```
