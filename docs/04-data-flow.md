# Data Flow & Pipeline

> [← Services Guide](03-services-guide.md) | [Configuration →](05-configuration.md)

---

## Table of Contents

- [Pipeline Overview](#pipeline-overview)
- [Message Lifecycle](#message-lifecycle)
- [Kafka Topics Deep Dive](#kafka-topics-deep-dive)
- [Schema Envelope Design](#schema-envelope-design)
- [Consumer Groups and Offset Management](#consumer-groups-and-offset-management)
- [Write Path — Telemetry Ingestion](#write-path--telemetry-ingestion)
- [Read Path — Live Fleet Query](#read-path--live-fleet-query)
- [Read Path — Historical Query](#read-path--historical-query)
- [Alert Generation Flow](#alert-generation-flow)
- [Flink Aggregation Flow](#flink-aggregation-flow)
- [Data Volume Estimates](#data-volume-estimates)

---

## Pipeline Overview

```
┌──────────────────────────────────────────────────────────────────────┐
│  WRITE PATH (data flows left → right)                                │
│                                                                      │
│  Simulator ──produce──▶ Kafka ──consume──▶ alerts-processor          │
│                                   │              │                   │
│                                   │         ┌────┴────┐             │
│                                   │         ▼         ▼             │
│                                   │       Redis    PostgreSQL        │
│                                   │      (live)    (alerts)         │
│                                   │                                  │
│                                   └──consume──▶ Kafka Connect        │
│                                                      │               │
│                                                      ▼               │
│                                               PostgreSQL             │
│                                              (vehicle_events)        │
│                                                                      │
│  READ PATH (API queries flow right ← left)                           │
│                                                                      │
│  Client ◀── FastAPI ◀── Redis    (live fleet — <5ms)                │
│  Client ◀── FastAPI ◀── PostgreSQL (history, alerts — <50ms)        │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Message Lifecycle

A single telemetry event from the moment it's generated to the moment it's visible in the API:

```
t=0ms    Simulator generates event for VH-0001
         payload = { vehicle_id: "VH-0001", speed_kmh: 85.3, ... }

t=1ms    Kafka producer.produce() called
         Message serialized to JSON + schema envelope
         Added to local producer batch buffer

t=5ms    Producer batch flushed to Kafka broker
         Broker writes to topic partition log on disk
         Broker returns ACK to producer

t=6ms    Kafka offset committed for partition
         Message available to all consumers at this offset

t=7ms    alerts-processor consumer.poll() returns message
         Rule evaluation: speed 85.3 > 80 → SPEEDING alert

t=8ms    Redis SETEX fleet:live:VH-0001 (live position updated)
         Kafka producer sends alert to urbanmove.alerts

t=9ms    PostgreSQL INSERT INTO alerts (alert record persisted)

t=50ms   Kafka Connect polls urbanmove.vehicle.telemetry
         Batches messages (default: 500 records)
         JDBC batch insert into vehicle_events

t=1000ms API GET /fleet/live → Redis MGET → returns updated position
t=1001ms API GET /alerts/recent → PostgreSQL SELECT → returns alert
```

---

## Kafka Topics Deep Dive

### `urbanmove.vehicle.telemetry`

**Role:** Primary data bus — all vehicle state flows through this topic.

```
Producers:  simulator (1 producer, 50 vehicles)
Consumers:  alerts-processor (group: urbanmove-alerts-processor)
            Kafka Connect    (group: connect-jdbc-sink-vehicle-events)
            Flink            (group: flink-vehicle-telemetry)

Partitions: 3
Strategy:   Round-robin (no explicit key → balanced distribution)
Retention:  72 hours (3 days of raw telemetry)
```

With 50 vehicles × 10 events/s = 500 msg/s × 3600s × 72h ≈ **130 million messages** max retention. At ~500 bytes/message ≈ **65 GB** peak storage (well within Fargate ephemeral storage).

### `urbanmove.alerts`

**Role:** Anomaly events only — sparse compared to telemetry.

```
Producers:  alerts-processor
Consumers:  Kafka Connect (group: connect-jdbc-sink-alerts)

Partitions: 3
Strategy:   Keyed by vehicle_id (alerts for same vehicle go to same partition)
```

### `urbanmove.congestion`

**Role:** Aggregated segment-level congestion data from Flink.

```
Producers:  Flink TaskManager (1-minute tumbling windows)
Consumers:  Kafka Connect (group: connect-jdbc-sink-congestion)

Partitions: 3
```

### `urbanmove.traffic.events`

**Role:** Duplicate of telemetry specifically for Flink consumption — decouples Flink schema from the main telemetry schema.

### `_connect-configs`, `_connect-offsets`, `_connect-status`

Internal Kafka Connect coordination topics. **These use `cleanup.policy=compact`** — only the latest value per key is kept. This allows Kafka Connect to recover its state after restarts by reading the compacted log as a state store.

---

## Schema Envelope Design

The simulator wraps every message in a Kafka Connect-compatible schema envelope. This eliminates the need for an external Schema Registry while still enabling schema-aware JDBC inserts.

### Full Schema Structure

```json
{
  "schema": {
    "type": "struct",
    "optional": false,
    "name": "vehicle_telemetry",
    "fields": [
      { "field": "vehicle_id",      "type": "string",  "optional": false },
      { "field": "latitude",        "type": "float64", "optional": true  },
      { "field": "longitude",       "type": "float64", "optional": true  },
      { "field": "speed_kmh",       "type": "float64", "optional": true  },
      { "field": "battery_level",   "type": "float64", "optional": true  },
      { "field": "engine_temp_c",   "type": "float64", "optional": true  },
      { "field": "road_segment_id", "type": "string",  "optional": true  },
      { "field": "status",          "type": "string",  "optional": true  },
      { "field": "timestamp",       "type": "string",  "optional": true  }
    ]
  },
  "payload": {
    "vehicle_id":      "VH-0001",
    "latitude":        40.7128,
    "longitude":       -74.0060,
    "speed_kmh":       85.3,
    "battery_level":   72.1,
    "engine_temp_c":   88.5,
    "road_segment_id": "SEG-0045",
    "status":          "active",
    "timestamp":       "2026-04-21T08:53:45.123Z"
  }
}
```

### Why Schema Envelopes?

Kafka Connect's `JsonConverter` with `schemas.enable=true` reads the `schema` field to understand the data structure. It then maps `payload` fields to PostgreSQL columns automatically. Without this, you would need either:
- A **Schema Registry** (extra service to manage)
- A custom **SMT (Single Message Transform)** to parse arbitrary JSON
- A custom **Java connector** to hard-code the schema

### alerts-processor Schema Handling

The alerts-processor receives the full envelope but only reads the `payload`:

```python
message = consumer.poll()
envelope = json.loads(message.value())
payload = envelope.get("payload", envelope)  # handles both envelope and raw
vehicle_id = payload["vehicle_id"]
```

The `get("payload", envelope)` fallback ensures the processor works with both schema-wrapped and plain JSON messages.

---

## Consumer Groups and Offset Management

### What Is a Consumer Group?

A consumer group is a logical grouping of consumers that collectively read a topic. Kafka assigns partitions to consumers within a group — each partition is handled by exactly one consumer at a time. This enables horizontal scaling: add more consumers to the group, and Kafka redistributes partitions.

### Groups in UrbanMove

| Group ID | Topic | Consumer |
|---|---|---|
| `urbanmove-alerts-processor` | `urbanmove.vehicle.telemetry` | alerts-processor |
| `connect-jdbc-sink-vehicle-events` | `urbanmove.vehicle.telemetry` | Kafka Connect |
| `connect-jdbc-sink-alerts` | `urbanmove.alerts` | Kafka Connect |
| `connect-jdbc-sink-congestion` | `urbanmove.congestion` | Kafka Connect |
| `flink-vehicle-source` | `urbanmove.traffic.events` | Flink |

### Offset Commit Behavior

**alerts-processor** uses `enable_auto_commit=True` with a 5-second interval. This means:
- On crash: up to 5 seconds of messages may be reprocessed
- Duplicate Redis writes are harmless (SETEX is idempotent)
- Duplicate alert inserts use `ON CONFLICT DO NOTHING` in PostgreSQL

**Kafka Connect** manages offsets via the `_connect-offsets` compacted topic. On restart, it reads the last committed offset and resumes exactly from that point — no duplicates, no gaps.

---

## Write Path — Telemetry Ingestion

```
1. simulator/vehicle_simulator.py

   VehicleState.tick()
     → update position, speed, battery, temp
     → wrap in schema envelope
     → kafka_producer.produce(
         topic="urbanmove.vehicle.telemetry",
         value=json.dumps(envelope).encode("utf-8")
       )
     → kafka_producer.poll(0)  # trigger delivery callbacks

2. Kafka Broker

   - Receives message on PLAINTEXT://kafka:9092
   - Assigns offset in partition (round-robin)
   - Acknowledges to producer
   - Message available to all consumer groups

3a. alerts-processor/processor.py

    consumer.poll(timeout_ms=100)
    → msg.value() → JSON decode → payload extract
    → rules.evaluate(payload)
    → if alerts:
        producer.produce("urbanmove.alerts", ...)
        db_cursor.execute("INSERT INTO alerts ...")
    → redis.setex("fleet:live:{id}", 300, json.dumps(payload))

3b. Kafka Connect (parallel)

    JdbcSinkTask.put(records)
    → batch accumulates up to 500 records OR 1000ms
    → PreparedStatement batch execute:
       INSERT INTO vehicle_events (vehicle_id, latitude, ...) VALUES (?,?,...)
    → commit offsets to _connect-offsets
```

---

## Read Path — Live Fleet Query

```
GET /fleet/live

1. FastAPI main.py

   @app.get("/fleet/live")
   async def fleet_live():
       keys = redis_client.keys("fleet:live:*")    # scan all vehicle keys
       if not keys:
           return {"count": 0, "vehicles": []}
       
       values = redis_client.mget(keys)             # bulk fetch
       vehicles = [json.loads(v) for v in values if v]
       return {"count": len(vehicles), "vehicles": vehicles}

2. Redis ElastiCache

   KEYS fleet:live:* → returns ["fleet:live:VH-0001", ..., "fleet:live:VH-0050"]
   MGET fleet:live:VH-0001 ... → returns 50 JSON strings

   Latency: ~1-2ms (within VPC)
```

**Note:** Using `KEYS` in production with large datasets is blocking. For scale, replace with `SCAN` cursor iteration or use a Redis set (`fleet:active`) to track active vehicle IDs.

---

## Read Path — Historical Query

```
GET /fleet/history/VH-0001?limit=100

1. FastAPI main.py

   @app.get("/fleet/history/{vehicle_id}")
   async def fleet_history(vehicle_id: str, limit: int = 100):
       with get_db_connection() as conn:
           cursor = conn.cursor()
           cursor.execute("""
               SELECT vehicle_id, latitude, longitude, speed_kmh,
                      battery_level, engine_temp_c, road_segment_id,
                      status, timestamp
               FROM vehicle_events
               WHERE vehicle_id = %s
               ORDER BY timestamp DESC
               LIMIT %s
           """, (vehicle_id, limit))
           rows = cursor.fetchall()
       return {"vehicle_id": vehicle_id, "events": rows}

2. PostgreSQL RDS

   Seq scan on vehicle_events WHERE vehicle_id = 'VH-0001'
   Uses index: idx_vehicle_events_vehicle_id
   With 57k+ rows and 50 vehicles: ~1140 rows per vehicle
   Query time: ~5-15ms
```

---

## Alert Generation Flow

```
Telemetry message received
          │
          ▼
Rule evaluation (O(1) per message)
          │
    ┌─────┴─────┐
    │           │
  ALERT       NO ALERT
    │           │
    │           └──▶ Update Redis live cache only
    │
    ▼
1. Produce to urbanmove.alerts topic
   Schema envelope:
   {
     "schema": { ... alert schema ... },
     "payload": {
       "id": "uuid",
       "alert_type": "speeding",
       "severity": "warning",
       "vehicle_id": "VH-0030",
       "segment_id": "SEG-0015",
       "message": "Vehicle VH-0030 speeding at 85.0 km/h",
       "created_at": "2026-04-21T..."
     }
   }

2. Insert into PostgreSQL alerts table directly
   (Belt-and-suspenders: also done by Kafka Connect from the alerts topic)

3. Kafka Connect picks up from urbanmove.alerts
   JDBC Sink → INSERT INTO alerts ...
   (If direct insert already exists: ON CONFLICT DO NOTHING)
```

---

## Flink Aggregation Flow

```
urbanmove.traffic.events (produced by simulator)
          │
          ▼
Flink Source (KafkaSource)
  - Consumer group: flink-vehicle-source
  - Watermark strategy: bounded out-of-orderness 5 seconds
          │
          ▼
Tumbling Window (1 minute)
  - Group by: road_segment_id
  - Aggregate: AVG(speed_kmh), COUNT(*)
          │
          ▼
Flink Sink (KafkaSink → urbanmove.congestion)
  {
    "segment_id": "SEG-0045",
    "avg_speed": 42.3,
    "vehicle_count": 8,
    "window_start": "2026-04-21T08:53:00Z",
    "window_end": "2026-04-21T08:54:00Z"
  }
          │
          ▼
Kafka Connect JDBC Sink → congestion_snapshots table
          │
          ▼
FastAPI /congestion/hotspots
  SELECT segment_id, AVG(avg_speed)
  FROM congestion_snapshots
  WHERE recorded_at > NOW() - INTERVAL '10 minutes'
  GROUP BY segment_id
  HAVING AVG(avg_speed) < 30   -- slow segments = congested
  ORDER BY avg_speed ASC
  LIMIT 10
```

---

## Data Volume Estimates

### Current (50 vehicles, 10 events/sec)

| Metric | Value |
|---|---|
| Kafka throughput | ~500 msg/s, ~250 KB/s |
| vehicle_events inserts/sec | ~500 rows/s |
| vehicle_events rows/day | ~43.2 million |
| Redis writes/sec | ~500 SETEX/s |
| Redis active set size | 50 keys × ~500 bytes = ~25 KB |
| alerts generated | ~5-10% of events = ~25-50/s |
| PostgreSQL storage growth | ~500 bytes × 43.2M = ~20 GB/day |
| Kafka topic retention (72h) | ~65 GB |

### Scaling to 1,000 vehicles

| Metric | Value |
|---|---|
| Kafka throughput | ~10,000 msg/s, ~5 MB/s |
| Required: increase partitions | 3 → 30 |
| Required: add consumer instances | 1 → 10 alerts-processors |
| PostgreSQL | db.t3.large or Aurora |
| Redis | cache.t3.small |
| ECS Fargate CPU | ~4× current sizing |
