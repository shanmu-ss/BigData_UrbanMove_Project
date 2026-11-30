Here is the complete guide:

---

# UrbanMove — Complete Service Guide & Testing Handbook

---

## Architecture: How Data Flows

```
Vehicle Simulator (Python)
        │
        │  publishes JSON events every 100ms
        ▼
   Apache Kafka (KRaft)
   ├── urbanmove.vehicle.telemetry   (6 partitions, 7 days)
   ├── urbanmove.traffic.events      (3 partitions, 7 days)
   ├── urbanmove.alerts.congestion   (3 partitions, 1 day)
   ├── urbanmove.alerts.anomaly      (3 partitions, 1 day)
   ├── urbanmove.eta.updates         (3 partitions, 1 hour)
   ├── urbanmove.fleet.heatmap       (3 partitions, 1 hour)
   ├── urbanmove.routing.results     (3 partitions, 1 hour)
   └── urbanmove.dlq.*               (dead-letter queues)
        │
        ├──► Kafka Connect (JDBC Sink)
        │         │
        │         ▼
        │    PostgreSQL
        │    ├── vehicle_events       (partitioned table)
        │    ├── congestion_snapshots
        │    ├── users, vehicles, trips
        │    └── alerts
        │
        └──► Apache Flink (ready for stream jobs)

Prometheus ──► scrapes Flink metrics at :9249
Grafana    ──► queries Prometheus + PostgreSQL
Kafka UI   ──► browse topics, messages, connectors
```

---

## Service URLs & Credentials

| Service | URL | Credentials |
|---|---|---|
| Kafka UI | http://localhost:8080 | none |
| Flink Web UI | http://localhost:8082 | none |
| Kafka Connect REST | http://localhost:8083 | none |
| Grafana | http://localhost:3000 | admin / VanakamUrban@666 |
| Prometheus | http://localhost:9090 | none |
| PostgreSQL | localhost:5432 | urbanmove / VanakamUrban@666 |
| Redis | localhost:6379 | VanakamUrban@666 |

---

## Section 1 — Verify All Containers Are Running

```bash
docker compose ps
```

Expected output — every service should show `running` or `healthy`:

```
NAME                        STATUS          PORTS
urbanmove-kafka             running(healthy) 0.0.0.0:9092->9092/tcp
urbanmove-postgres          running(healthy) 0.0.0.0:5432->5432/tcp
urbanmove-redis             running(healthy) 0.0.0.0:6379->6379/tcp
urbanmove-kafka-connect     running(healthy) 0.0.0.0:8083->8083/tcp
urbanmove-kafka-ui          running         0.0.0.0:8080->8080/tcp
urbanmove-flink-jm          running(healthy) 0.0.0.0:8082->8081/tcp
urbanmove-flink-tm          running
urbanmove-simulator         running
urbanmove-prometheus        running         0.0.0.0:9090->9090/tcp
urbanmove-grafana           running         0.0.0.0:3000->3000/tcp
```

---

## Section 2 — Testing Kafka

### 2.1 Confirm all topics exist

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list | sort
```

You should see all 10 `urbanmove.*` topics.

### 2.2 Inspect a topic's configuration

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic urbanmove.vehicle.telemetry
```

Look for: `PartitionCount: 6`, `ReplicationFactor: 1`, `retention.ms=604800000`.

### 2.3 Consume live messages from the telemetry topic

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic urbanmove.vehicle.telemetry \
  --from-beginning \
  --max-messages 3
```

Expected — you should see JSON like:
```json
{"vehicle_id":"VH-0001","vehicle_type":"taxi","timestamp":"2026-04-11T14:30:45+00:00","latitude":40.718234,"longitude":-74.001234,"speed_kmh":32.5,"heading_degrees":127.3,"road_segment_id":"SEG-0042","status":"active","passenger_count":2,"battery_level":78.3,"engine_temp_c":83.1}
```

### 2.4 Consume traffic events

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic urbanmove.traffic.events \
  --from-beginning \
  --max-messages 3
```

### 2.5 Check consumer group lag (how far behind consumers are)

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group urbanmove-connect-cluster
```

The `LAG` column tells you how many unprocessed messages the connector has pending. Should be near 0 in steady state.

### 2.6 Check how many messages are in a topic

```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic urbanmove.vehicle.telemetry \
  --time -1
```

This prints the latest offset per partition. Sum them all — that's the total messages produced.

---

## Section 3 — Kafka UI (http://localhost:8080)

### What to look at:

**Brokers tab**
- Should show 1 broker, cluster ID `MkU3OEVBNTcwNTJENDM2Qg==`
- Check `Disk Usage` and `Partition Count`

**Topics tab**
- Click any topic → `Messages` tab to browse raw events
- Click `urbanmove.vehicle.telemetry` → set `Offset Type: Earliest`, `Limit: 20`, hit `Search`
- `Consumers` tab shows which consumer groups are subscribed

**Kafka Connect tab**
- Shows both connectors (`jdbc-sink-vehicle-events`, `jdbc-sink-congestion-snapshots`)
- Status should be `RUNNING`
- Click a connector → `Tasks` tab → each task should show `RUNNING`

---

## Section 4 — Testing Kafka Connect

### 4.1 Check Connect is alive

```bash
curl -s http://localhost:8083/ | grep -o '"version":"[^"]*"'
```

### 4.2 List registered connectors

```bash
curl -s http://localhost:8083/connectors
```

Expected: `["jdbc-sink-vehicle-events","jdbc-sink-congestion-snapshots"]`

### 4.3 Check connector status in detail

```bash
curl -s http://localhost:8083/connectors/jdbc-sink-vehicle-events/status
```

Expected output:
```json
{
  "name": "jdbc-sink-vehicle-events",
  "connector": {"state": "RUNNING", "worker_id": "kafka-connect:8083"},
  "tasks": [{"id": 0, "state": "RUNNING", "worker_id": "kafka-connect:8083"},
             {"id": 1, "state": "RUNNING", "worker_id": "kafka-connect:8083"}]
}
```

If state is `FAILED`, get the error:
```bash
curl -s http://localhost:8083/connectors/jdbc-sink-vehicle-events/status | grep -A3 '"trace"'
```

### 4.4 List available connector plugins (confirm JDBC is loaded)

```bash
curl -s http://localhost:8083/connector-plugins | grep -o '"class":"[^"]*"'
```

You should see `io.confluent.connect.jdbc.JdbcSinkConnector` in the list.

### 4.5 Restart a failed connector task

```bash
curl -s -X POST http://localhost:8083/connectors/jdbc-sink-vehicle-events/tasks/0/restart
```

### 4.6 Watch Kafka Connect logs live

```bash
docker compose logs -f kafka-connect
```

Look for lines like:
- `Kafka Connect started` — startup complete
- `Executing sink task` — data is being written
- `ERROR` — something is failing

---

## Section 5 — Testing PostgreSQL

### 5.1 Connect to the database

```bash
docker exec -it urbanmove-postgres psql -U urbanmove -d urbanmove_db
```

You are now inside the psql shell. Type `\q` to exit.

### 5.2 Check all tables exist

```sql
\dt
```

Expected tables: `alerts`, `congestion_snapshots`, `route_recommendations`, `trips`, `users`, `vehicle_events`, `vehicle_events_default`, `vehicles`

### 5.3 Confirm seed data was loaded

```sql
SELECT username, role FROM users;
SELECT COUNT(*) AS vehicle_count FROM vehicles;
```

Expected: 4 users, 50 vehicles.

### 5.4 Check if Kafka Connect is writing vehicle events

```sql
SELECT vehicle_id, timestamp, speed_kmh, status
FROM vehicle_events
ORDER BY ingested_at DESC
LIMIT 10;
```

If rows appear and the `timestamp` column is updating, the full pipeline is working. If empty, the connector is not writing yet — check Section 4.3.

### 5.5 Check congestion snapshots

```sql
SELECT segment_id, congestion_score, average_speed_kmh, vehicle_count
FROM congestion_snapshots
ORDER BY ingested_at DESC
LIMIT 10;
```

### 5.6 Row counts — how fast is data accumulating?

```sql
SELECT
    'vehicle_events'       AS tbl, COUNT(*) AS rows FROM vehicle_events
UNION ALL
SELECT
    'congestion_snapshots' AS tbl, COUNT(*) AS rows FROM congestion_snapshots;
```

Run this twice 30 seconds apart — the counts should increase.

### 5.7 Live fleet view (latest position per vehicle)

```sql
SELECT vehicle_id, latitude, longitude, speed_kmh, status, timestamp
FROM vw_live_fleet
LIMIT 10;
```

### 5.8 Congestion hotspots (last 30 minutes)

```sql
SELECT segment_id, ROUND(avg_score::numeric, 3) AS avg_congestion, sample_count
FROM vw_congestion_hotspots
ORDER BY avg_congestion DESC
LIMIT 10;
```

### 5.9 Exit psql

```sql
\q
```

---

## Section 6 — Testing the Simulator

### 6.1 Watch live event stream

```bash
docker compose logs -f simulator
```

Expected output every few seconds:
```
2026-04-11 14:30:45 [INFO] Published 500 events | Latest: VH-0023 @ (40.712345, -73.998765) speed=28.3 km/h
2026-04-11 14:30:50 [INFO] Published 1,000 events | Latest: VH-0047 @ (40.724567, -74.012345) speed=45.1 km/h
```

### 6.2 Check simulator container health

```bash
docker inspect --format='{{.State.Status}}' urbanmove-simulator
```

Should return `running`. If `exited`, check logs for the error:
```bash
docker compose logs simulator
```

### 6.3 Verify simulator env variables

```bash
docker exec urbanmove-simulator env | grep -E "KAFKA|VEHICLES|EVENTS|CITY"
```

---

## Section 7 — Testing Redis

### 7.1 Connect to Redis

```bash
docker exec -it urbanmove-redis redis-cli -a VanakamUrban@666
```

### 7.2 Basic health check

```
PING
```
Expected: `PONG`

### 7.3 Check Redis info

```
INFO server
```

Look for `redis_version` and `uptime_in_seconds`.

### 7.4 Check memory usage

```
INFO memory
```

Look for `used_memory_human` — should be well under the 256mb limit.

### 7.5 Exit

```
EXIT
```

---

## Section 8 — Flink Web UI (http://localhost:8082)

### What to look at:

**Overview page**
- `Available Task Slots: 4` — Task Manager is connected with 4 slots
- `Running Jobs: 0` — No jobs deployed yet (Phase 1 — that's expected)
- `Completed Jobs: 0`

**Task Managers tab**
- Should show 1 Task Manager with `4 slots`
- Check memory breakdown: heap, managed, network

**Job Manager tab**
- Configuration tab shows all Flink settings
- Logs tab — useful for debugging

### 8.1 Verify via REST API

```bash
curl -s http://localhost:8082/overview
```

Expected:
```json
{"taskmanagers":1,"slots-total":4,"slots-available":4,"jobs-running":0,"jobs-finished":0,"jobs-cancelled":0,"jobs-failed":0}
```

---

## Section 9 — Prometheus (http://localhost:9090)

### 9.1 Check all scrape targets are UP

Go to **Status → Targets** in the browser.

Should show:
- `prometheus` — UP
- `flink-jobmanager` — UP (once Flink is running with a job)
- `flink-taskmanager` — UP

### 9.2 Query Flink metrics via browser

In the Prometheus query box, try:
```
flink_jobmanager_numRunningJobs
```

```
flink_taskmanager_Status_JVM_Memory_Heap_Used
```

### 9.3 Check Prometheus targets via API

```bash
curl -s http://localhost:9090/api/v1/targets | grep -o '"health":"[^"]*"'
```

---

## Section 10 — Grafana (http://localhost:3000)

### 10.1 Login
- Username: `admin`
- Password: `VanakamUrban@666`

### 10.2 Verify data sources are connected

Go to **Connections → Data Sources**:
- **Prometheus** → click `Save & Test` → should say `Data source is working`
- **PostgreSQL** → click `Save & Test` → should say `Database Connection OK`

### 10.3 Run an ad-hoc PostgreSQL query in Grafana

Go to **Explore** (compass icon) → select `PostgreSQL` data source → switch to `Code` mode → paste:

```sql
SELECT
  $__timeGroupAlias(ingested_at, '1m'),
  COUNT(*) AS events_per_minute
FROM vehicle_events
WHERE $__timeFilter(ingested_at)
GROUP BY 1
ORDER BY 1
```

This shows the event ingestion rate over time. You should see it ticking up every minute.

### 10.4 Run an ad-hoc Prometheus query

Go to **Explore** → select `Prometheus` → paste:
```
up
```

All configured scrape targets show their status (1 = up, 0 = down).

---

## Section 11 — End-to-End Pipeline Verification

This confirms the complete flow: Simulator → Kafka → Kafka Connect → PostgreSQL.

**Step 1:** Note current row count in vehicle_events:
```bash
docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db \
  -c "SELECT COUNT(*) FROM vehicle_events;"
```

**Step 2:** Wait 60 seconds.

**Step 3:** Check count again:
```bash
docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db \
  -c "SELECT COUNT(*) FROM vehicle_events;"
```

Count should have increased. With default settings (10 events/sec, connector flushing every 10s), you should see ~100–600 new rows per minute.

**Step 4:** Find the most active vehicle right now:
```bash
docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db -c "
SELECT vehicle_id, COUNT(*) AS event_count,
       ROUND(AVG(speed_kmh)::numeric, 1) AS avg_speed,
       MAX(timestamp) AS last_seen
FROM vehicle_events
GROUP BY vehicle_id
ORDER BY event_count DESC
LIMIT 5;
"
```

**Step 5:** Check if any messages went to the dead-letter queue (should be 0 if all is well):
```bash
docker exec urbanmove-kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic urbanmove.dlq.vehicle-events \
  --time -1
```

All partition offsets should be `0` (no dead-letter messages).

---

## Section 12 — Useful Operational Commands

**Stop all services (keeps data):**
```bash
docker compose down
```

**Start everything back up:**
```bash
docker compose up -d
```

**Wipe everything and start fresh:**
```bash
docker compose down -v
docker compose up -d
```

**View logs for any service:**
```bash
docker compose logs -f kafka
docker compose logs -f kafka-connect
docker compose logs -f postgres
docker compose logs -f simulator
docker compose logs -f flink-jobmanager
```

**Check resource usage (CPU/memory per container):**
```bash
docker stats --no-stream
```

**Pause the simulator (stop producing events without killing it):**
```bash
docker compose pause simulator
```

**Resume it:**
```bash
docker compose unpause simulator
```

---

## What's Working vs What Comes Next

| Component | Status | Purpose |
|---|---|---|
| Kafka (10 topics) | Running | Message backbone |
| Simulator (50 vehicles) | Running | Produces 10 events/sec |
| Kafka Connect (2 connectors) | Running | Streams events into PostgreSQL |
| PostgreSQL (full schema) | Running | Persistent storage |
| Redis | Running | Ready for caching (Phase 2) |
| Flink (Job+Task Manager) | Running idle | Ready for stream processing jobs (Phase 2) |
| Prometheus + Grafana | Running | Observability |

Phase 2 involves writing and submitting Flink jobs to the cluster — those jobs would consume from `urbanmove.vehicle.telemetry`, compute congestion scores and anomalies, and publish results to the alert topics.