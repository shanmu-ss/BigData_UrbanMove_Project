# API Reference

> [← Deployment Guide](06-deployment-guide.md) | [Monitoring →](08-monitoring.md)

---

## Overview

**Base URL (AWS):** `http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com`
**Base URL (Local):** `http://localhost:8000`
**Framework:** FastAPI + Uvicorn (Python 3.11)
**Interactive Docs:** `{BASE_URL}/docs` (Swagger UI)
**OpenAPI Schema:** `{BASE_URL}/openapi.json`

All responses are `Content-Type: application/json`. All timestamps are ISO 8601 UTC.

---

## Endpoints

### `GET /health`

System health check. Used by ALB for target group health checks.

**Response 200 — healthy**
```json
{
  "status": "healthy",
  "postgres": "ok",
  "redis": "ok",
  "timestamp": "2026-04-21T09:00:00.000Z"
}
```

**Response 200 — degraded** (returned even when degraded, so ALB doesn't route away — change to 503 in production)
```json
{
  "status": "degraded",
  "postgres": "error",
  "redis": "ok",
  "timestamp": "2026-04-21T09:00:00.000Z"
}
```

**Example:**
```bash
curl http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com/health
```

---

### `GET /stats/overview`

Fleet-wide KPIs aggregated from PostgreSQL and Redis.

**Response 200**
```json
{
  "total_events": 57085,
  "total_snapshots": 0,
  "active_vehicles": 50,
  "alerts_last_hour": 94,
  "hotspots": 0,
  "live_cache_size": 50
}
```

| Field | Source | Description |
|---|---|---|
| `total_events` | PostgreSQL `COUNT(*) FROM vehicle_events` | All telemetry rows ever ingested |
| `total_snapshots` | PostgreSQL `COUNT(*) FROM congestion_snapshots` | Flink aggregation output rows |
| `active_vehicles` | PostgreSQL `COUNT(DISTINCT vehicle_id) FROM vehicle_events WHERE timestamp > NOW() - 1h` | Vehicles seen in last hour |
| `alerts_last_hour` | PostgreSQL `COUNT(*) FROM alerts WHERE created_at > NOW() - 1h` | Anomaly events in last 60 min |
| `hotspots` | PostgreSQL congestion query | Segments with avg speed < 30 km/h |
| `live_cache_size` | Redis `KEYS fleet:live:*` | Vehicles with non-expired Redis entry |

**Example:**
```bash
curl http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com/stats/overview
```

---

### `GET /fleet/live`

All vehicles with a live Redis cache entry (updated within last 5 minutes).

**Query Parameters:** None

**Response 200**
```json
{
  "count": 50,
  "vehicles": [
    {
      "vehicle_id": "VH-0045",
      "latitude": 40.711975,
      "longitude": -73.93106,
      "speed_kmh": 46.63,
      "status": "active",
      "road_segment_id": "SEG-0085",
      "battery_level": 69.5,
      "timestamp": "2026-04-21T09:00:00.123Z"
    }
    // ... 49 more vehicles
  ]
}
```

**Data Source:** Redis `KEYS fleet:live:* → MGET`
**Latency:** < 5ms (in-memory read within VPC)
**Staleness:** Up to 100ms (rate of simulator updates)

**Example:**
```bash
curl http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com/fleet/live
```

---

### `GET /fleet/vehicle/{vehicle_id}`

Live state and recent history for a single vehicle.

**Path Parameters:**

| Parameter | Type | Example |
|---|---|---|
| `vehicle_id` | string | `VH-0001` |

**Response 200**
```json
{
  "vehicle_id": "VH-0001",
  "live": {
    "latitude": 40.7128,
    "longitude": -74.0060,
    "speed_kmh": 55.2,
    "status": "active",
    "road_segment_id": "SEG-0012",
    "battery_level": 82.1,
    "timestamp": "2026-04-21T09:00:00.123Z"
  },
  "recent_events": [
    {
      "latitude": 40.7128,
      "longitude": -74.0060,
      "speed_kmh": 55.2,
      "battery_level": 82.1,
      "engine_temp_c": 78.3,
      "road_segment_id": "SEG-0012",
      "status": "active",
      "timestamp": "2026-04-21T09:00:00.000Z"
    }
    // ... up to 20 events
  ]
}
```

**Response 404** — vehicle not found in Redis or PostgreSQL
```json
{"detail": "Vehicle VH-9999 not found"}
```

**Data Source:** Redis (live field) + PostgreSQL `vehicle_events` (recent_events)

**Example:**
```bash
curl http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com/fleet/vehicle/VH-0001
```

---

### `GET /fleet/history/{vehicle_id}`

Full historical telemetry for a vehicle, paginated.

**Path Parameters:**

| Parameter | Type | Example |
|---|---|---|
| `vehicle_id` | string | `VH-0001` |

**Query Parameters:**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | integer | `100` | Max rows to return (max 1000) |
| `offset` | integer | `0` | Pagination offset |

**Response 200**
```json
{
  "vehicle_id": "VH-0001",
  "total": 1140,
  "limit": 100,
  "offset": 0,
  "events": [
    {
      "id": 123456,
      "vehicle_id": "VH-0001",
      "latitude": 40.7128,
      "longitude": -74.0060,
      "speed_kmh": 55.2,
      "battery_level": 82.1,
      "engine_temp_c": 78.3,
      "road_segment_id": "SEG-0012",
      "status": "active",
      "timestamp": "2026-04-21T09:00:00.000Z"
    }
    // ...
  ]
}
```

**SQL Query:**
```sql
SELECT * FROM vehicle_events
WHERE vehicle_id = $1
ORDER BY timestamp DESC
LIMIT $2 OFFSET $3
```

**Example:**
```bash
# First page
curl "http://.../fleet/history/VH-0001?limit=50"

# Second page
curl "http://.../fleet/history/VH-0001?limit=50&offset=50"
```

---

### `GET /congestion/hotspots`

Road segments with slow average speed in the last 10 minutes.

**Query Parameters:**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | integer | `10` | Max segments to return |
| `threshold_kmh` | float | `30.0` | Max avg speed to qualify as hotspot |

**Response 200**
```json
{
  "count": 3,
  "threshold_kmh": 30.0,
  "hotspots": [
    {
      "segment_id": "SEG-0045",
      "avg_speed_kmh": 12.3,
      "vehicle_count": 5,
      "last_updated": "2026-04-21T09:00:00.000Z"
    }
  ]
}
```

**SQL Query:**
```sql
SELECT segment_id,
       AVG(avg_speed)     AS avg_speed_kmh,
       SUM(vehicle_count) AS vehicle_count,
       MAX(recorded_at)   AS last_updated
FROM congestion_snapshots
WHERE recorded_at > NOW() - INTERVAL '10 minutes'
GROUP BY segment_id
HAVING AVG(avg_speed) < $1
ORDER BY avg_speed_kmh ASC
LIMIT $2
```

**Example:**
```bash
curl "http://.../congestion/hotspots?limit=5&threshold_kmh=25"
```

---

### `GET /congestion/segment/{segment_id}`

Congestion time series for a specific road segment.

**Path Parameters:**

| Parameter | Type | Example |
|---|---|---|
| `segment_id` | string | `SEG-0045` |

**Query Parameters:**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `minutes` | integer | `60` | Lookback window in minutes |

**Response 200**
```json
{
  "segment_id": "SEG-0045",
  "lookback_minutes": 60,
  "data_points": [
    {
      "avg_speed_kmh": 12.3,
      "vehicle_count": 5,
      "recorded_at": "2026-04-21T09:00:00.000Z"
    },
    {
      "avg_speed_kmh": 18.7,
      "vehicle_count": 3,
      "recorded_at": "2026-04-21T08:59:00.000Z"
    }
  ]
}
```

**Example:**
```bash
curl "http://.../congestion/segment/SEG-0045?minutes=30"
```

---

### `GET /alerts/recent`

Most recent alerts across all vehicles, with optional severity filter.

**Query Parameters:**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | integer | `50` | Max alerts to return |
| `severity` | string | `null` | Filter: `warning`, `critical`, `info` |
| `vehicle_id` | string | `null` | Filter to single vehicle |

**Response 200**
```json
{
  "count": 50,
  "alerts": [
    {
      "id": "6527e1d8-5e4d-4ed9-bc95-4f5138b62586",
      "alert_type": "speeding",
      "severity": "warning",
      "segment_id": "SEG-0015",
      "vehicle_id": "VH-0030",
      "message": "Vehicle VH-0030 speeding at 85.0 km/h",
      "created_at": "2026-04-21T09:00:00.000Z"
    }
    // ...
  ]
}
```

**Alert Types:**

| Type | Severity | Trigger Condition |
|---|---|---|
| `speeding` | `warning` | speed_kmh > 80 |
| `overheating` | `critical` | engine_temp_c > 100 |
| `low_battery` | `warning` | battery_level < 15% |
| `maintenance_required` | `info` | status == "maintenance" |

**SQL Query:**
```sql
SELECT id, alert_type, severity, vehicle_id, segment_id, message, created_at
FROM alerts
WHERE ($1::text IS NULL OR severity = $1)
  AND ($2::text IS NULL OR vehicle_id = $2)
ORDER BY created_at DESC
LIMIT $3
```

**Examples:**
```bash
# All recent alerts
curl "http://.../alerts/recent"

# Only critical alerts
curl "http://.../alerts/recent?severity=critical&limit=20"

# Alerts for one vehicle
curl "http://.../alerts/recent?vehicle_id=VH-0030"
```

---

### `GET /alerts/summary`

Alert counts grouped by type, over configurable time window.

**Query Parameters:**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `hours` | integer | `24` | Lookback window in hours |

**Response 200**
```json
{
  "window_hours": 24,
  "total": 1247,
  "by_type": {
    "speeding": 842,
    "low_battery": 283,
    "overheating": 95,
    "maintenance_required": 27
  },
  "by_severity": {
    "warning": 1125,
    "critical": 95,
    "info": 27
  }
}
```

**Example:**
```bash
curl "http://.../alerts/summary?hours=6"
```

---

### `GET /route/recommend`

Basic route recommendation that avoids congested segments.

**Query Parameters:**

| Parameter | Type | Required | Description |
|---|---|---|---|
| `origin_segment` | string | Yes | Starting road segment ID |
| `destination_segment` | string | Yes | Target road segment ID |

**Response 200**
```json
{
  "origin": "SEG-0001",
  "destination": "SEG-0099",
  "recommended_route": ["SEG-0001", "SEG-0015", "SEG-0042", "SEG-0099"],
  "avoided_segments": ["SEG-0030", "SEG-0031"],
  "estimated_travel_time_minutes": 12.5,
  "congestion_score": 0.23
}
```

**Response 404** — one or both segments not found
```json
{"detail": "Segment SEG-9999 not found"}
```

**Logic:** Excludes segments appearing in `congestion_hotspots` (avg speed < 30 km/h in last 10 minutes). Returns shortest path avoiding those segments.

**Example:**
```bash
curl "http://.../route/recommend?origin_segment=SEG-0001&destination_segment=SEG-0099"
```

---

## Error Responses

All errors follow a consistent format:

```json
{
  "detail": "Human-readable error message"
}
```

| HTTP Status | Meaning |
|---|---|
| `200` | Success |
| `404` | Resource not found (vehicle_id, segment_id) |
| `422` | Validation error (invalid query parameters) |
| `500` | Internal server error (DB connection failure, etc.) |

**Validation error example:**
```json
{
  "detail": [
    {
      "loc": ["query", "limit"],
      "msg": "value is not a valid integer",
      "type": "type_error.integer"
    }
  ]
}
```

---

## Using the Interactive Docs

FastAPI auto-generates Swagger UI at `/docs`:

```
http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com/docs
```

Features:
- Try any endpoint directly in the browser
- See full request/response schemas
- Download OpenAPI 3.0 spec at `/openapi.json`

---

## Client Code Examples

### Python

```python
import httpx

BASE = "http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com"

# Get live fleet
resp = httpx.get(f"{BASE}/fleet/live")
fleet = resp.json()
print(f"{fleet['count']} vehicles online")

# Get recent critical alerts
resp = httpx.get(f"{BASE}/alerts/recent", params={"severity": "critical", "limit": 10})
alerts = resp.json()
for alert in alerts["alerts"]:
    print(f"{alert['vehicle_id']}: {alert['message']}")
```

### JavaScript / Node.js

```javascript
const BASE = "http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com";

// Get stats overview
const res = await fetch(`${BASE}/stats/overview`);
const stats = await res.json();
console.log(`Total events: ${stats.total_events}`);
console.log(`Active vehicles: ${stats.active_vehicles}`);
console.log(`Alerts last hour: ${stats.alerts_last_hour}`);
```

### curl One-liners

```bash
BASE="http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com"

# Health check
curl -s $BASE/health | python3 -m json.tool

# Fleet overview (count only)
curl -s $BASE/fleet/live | python3 -c "import json,sys; d=json.load(sys.stdin); print(f'{d[\"count\"]} vehicles online')"

# Latest critical alerts
curl -s "$BASE/alerts/recent?severity=critical&limit=5" | python3 -m json.tool

# Vehicle detail
curl -s $BASE/fleet/vehicle/VH-0001 | python3 -m json.tool

# Congestion hotspots
curl -s $BASE/congestion/hotspots | python3 -m json.tool
```
