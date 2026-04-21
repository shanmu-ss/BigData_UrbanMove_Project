# API Reference

> [← Deployment Guide](06-deployment-guide.md) | [Monitoring →](08-monitoring.md)

---

## Table of Contents

- [Base URL](#base-url)
- [GET /health](#get-health)
- [GET /stats/overview](#get-statsoverview)
- [GET /fleet/live](#get-fleetlive)
- [GET /fleet/vehicle/{id}](#get-fleetvehicleid)
- [GET /fleet/history/{id}](#get-fleethistoryid)
- [GET /congestion/hotspots](#get-congestionhotspots)
- [GET /congestion/segment/{id}](#get-congestionsegmentid)
- [GET /alerts/recent](#get-alertsrecent)
- [GET /alerts/summary](#get-alertssummary)
- [POST /route/recommend](#post-routerecommend)
- [Error Responses](#error-responses)

---

## Base URL

```
Production (AWS): http://urbanmove-prod-alb-1546679543.us-east-1.elb.amazonaws.com
Local:            http://localhost:8000
OpenAPI docs:     http://localhost:8000/docs   (Swagger UI)
```

---

## GET /health

Health check. Used by ALB to determine target health. Returns `503` if either dependency is unavailable.

**Response:**
```json
{
  "status": "ok",
  "checks": {
    "postgres": "ok",
    "redis":    "ok"
  }
}
```

**ALB Health Check configuration:**
- Interval: 30s
- Timeout: 5s
- Healthy threshold: 2 consecutive 200s
- Unhealthy threshold: 3 consecutive non-200s

```bash
curl http://$ALB/health
```

---

## GET /stats/overview

Aggregated platform metrics. Combines PostgreSQL counts and Redis key count.

**Response:**
```json
{
  "total_events":     57085,
  "total_snapshots":  0,
  "active_vehicles":  50,
  "alerts_last_hour": 24,
  "hotspots":         3,
  "live_cache_size":  50
}
```

| Field | Source | Description |
|---|---|---|
| `total_events` | PostgreSQL `COUNT(*) FROM vehicle_events` | All ingested telemetry |
| `total_snapshots` | PostgreSQL `COUNT(*) FROM congestion_snapshots` | Flink window outputs |
| `active_vehicles` | PostgreSQL `COUNT(DISTINCT vehicle_id)` where `timestamp > NOW()-5min` | Vehicles active last 5 min |
| `alerts_last_hour` | PostgreSQL `COUNT(*) FROM alerts` where `created_at > NOW()-1h` | Recent anomalies |
| `hotspots` | PostgreSQL `COUNT(*) FROM vw_congestion_hotspots` | Segments with avg_score > 0.5 |
| `live_cache_size` | Redis `KEYS fleet:live:*` | Live vehicles in cache |

```bash
curl http://$ALB/stats/overview
```

---

## GET /fleet/live

Returns all vehicles currently in the Redis live cache (last 5 minutes of activity).

**Query Parameters:**

| Parameter | Type | Default | Max | Description |
|---|---|---|---|---|
| `limit` | int | 100 | 500 | Maximum vehicles to return |

**Response:**
```json
{
  "count": 50,
  "vehicles": [
    {
      "vehicle_id":      "VH-0023",
      "latitude":        40.7392,
      "longitude":       -73.9876,
      "speed_kmh":       47.3,
      "status":          "active",
      "road_segment_id": "SEG-0047",
      "battery_level":   72.4,
      "timestamp":       "2026-04-21T14:22:31+00:00"
    }
  ]
}
```

**Status values:** `active`, `idle`, `stopped`, `maintenance`

```bash
curl "http://$ALB/fleet/live?limit=10"
```

---

## GET /fleet/vehicle/{id}

Returns the latest state of a single vehicle from Redis. Returns `404` if the vehicle has not transmitted in the last 5 minutes.

**Path parameter:** `vehicle_id` — e.g. `VH-0023`

**Response:** Same structure as a single vehicle in `/fleet/live`

**404 response:**
```json
{"detail": "Vehicle VH-9999 not in live cache"}
```

```bash
curl http://$ALB/fleet/vehicle/VH-0023
```

---

## GET /fleet/history/{id}

Returns historical telemetry events for a vehicle from PostgreSQL.

**Path parameter:** `vehicle_id`

**Query Parameters:**

| Parameter | Default | Max | Description |
|---|---|---|---|
| `limit` | 50 | 500 | Number of events to return |

**Response:**
```json
{
  "vehicle_id": "VH-0023",
  "count": 50,
  "events": [
    {
      "vehicle_id":      "VH-0023",
      "timestamp":       "2026-04-21T14:22:31+00:00",
      "latitude":        40.7392,
      "longitude":       -73.9876,
      "speed_kmh":       47.3,
      "road_segment_id": "SEG-0047",
      "status":          "active",
      "battery_level":   72.4,
      "engine_temp_c":   88.1
    }
  ]
}
```

Events are ordered `timestamp DESC` (most recent first).

```bash
curl "http://$ALB/fleet/history/VH-0023?limit=10"
```

---

## GET /congestion/hotspots

Returns road segments with high congestion (average score > 0.5 in the last 30 minutes). Uses the `vw_congestion_hotspots` PostgreSQL view.

**Response:**
```json
{
  "count": 3,
  "hotspots": [
    {
      "segment_id":    "SEG-0047",
      "avg_score":     0.82,
      "max_score":     0.95,
      "sample_count":  12,
      "last_seen":     "2026-04-21T14:20:00+00:00"
    }
  ]
}
```

| Field | Description |
|---|---|
| `avg_score` | Average congestion 0.0 (free flow) to 1.0 (gridlock) |
| `max_score` | Peak congestion in the window |
| `sample_count` | Number of Flink window outputs |
| `last_seen` | Timestamp of most recent snapshot |

```bash
curl http://$ALB/congestion/hotspots
```

---

## GET /congestion/segment/{id}

Returns congestion history for a specific road segment.

**Path parameter:** `segment_id` — e.g. `SEG-0047`

**Query Parameters:**

| Parameter | Default | Max | Description |
|---|---|---|---|
| `limit` | 100 | 500 | Number of snapshots |

**Response:**
```json
{
  "segment_id": "SEG-0047",
  "count": 15,
  "snapshots": [
    {
      "segment_id":       "SEG-0047",
      "timestamp":        "2026-04-21T14:22:00+00:00",
      "congestion_score": 0.73,
      "average_speed_kmh": 16.2,
      "vehicle_count":    8,
      "incident_detected": false
    }
  ]
}
```

```bash
curl "http://$ALB/congestion/segment/SEG-0047?limit=5"
```

---

## GET /alerts/recent

Returns the most recent anomaly alerts from PostgreSQL.

**Query Parameters:**

| Parameter | Default | Options | Description |
|---|---|---|---|
| `limit` | 50 | 1–500 | Number of alerts |
| `severity` | — | `info`, `warning`, `critical` | Filter by severity |

**Response:**
```json
{
  "count": 5,
  "alerts": [
    {
      "id":          "6527e1d8-5e4d-4ed9-bc95-4f5138b62586",
      "alert_type":  "speeding",
      "severity":    "warning",
      "segment_id":  "SEG-0015",
      "vehicle_id":  "VH-0030",
      "message":     "Vehicle VH-0030 speeding at 85.6 km/h on SEG-0015",
      "resolved":    false,
      "created_at":  "2026-04-21T09:00:20.462281+00:00"
    }
  ]
}
```

**Alert types:**

| Type | Severity | Trigger |
|---|---|---|
| `speeding` | warning | `speed_kmh > 80` |
| `overheating` | critical | `engine_temp_c > 100` |
| `low_battery` | warning | `battery_level < 15%` |
| `maintenance` | info | `status == "maintenance"` |

```bash
# All recent alerts
curl http://$ALB/alerts/recent

# Only critical alerts
curl "http://$ALB/alerts/recent?severity=critical"

# Last 10 warnings
curl "http://$ALB/alerts/recent?severity=warning&limit=10"
```

---

## GET /alerts/summary

Returns alert counts grouped by type and severity for the last hour.

**Response:**
```json
{
  "window": "1h",
  "groups": [
    {"alert_type": "speeding",    "severity": "warning",  "count": 142},
    {"alert_type": "low_battery", "severity": "warning",  "count": 23},
    {"alert_type": "overheating", "severity": "critical", "count": 4},
    {"alert_type": "maintenance", "severity": "info",     "count": 2}
  ]
}
```

Groups are ordered by count descending.

```bash
curl http://$ALB/alerts/summary
```

---

## POST /route/recommend

Returns a route recommendation that avoids heavily congested road segments. Uses straight-line distance (no routing graph — placeholder for ML integration).

**Query Parameters:**

| Parameter | Type | Description |
|---|---|---|
| `origin_lat` | float | Origin latitude |
| `origin_lon` | float | Origin longitude |
| `dest_lat` | float | Destination latitude |
| `dest_lon` | float | Destination longitude |

**Response:**
```json
{
  "origin":   {"lat": 40.7128, "lon": -74.0060},
  "dest":     {"lat": 40.7580, "lon": -73.9855},
  "distance_km":            5.72,
  "estimated_duration_min": 8,
  "avoid_segments": [
    {"segment_id": "SEG-0047", "avg_score": 0.82},
    {"segment_id": "SEG-0123", "avg_score": 0.75}
  ],
  "confidence": 0.85
}
```

**Duration estimate logic:**
- `< 5 congested hotspots` → estimated speed 45 km/h
- `≥ 5 congested hotspots` → estimated speed 35 km/h

```bash
curl -X POST "http://$ALB/route/recommend?\
origin_lat=40.7128&origin_lon=-74.0060&\
dest_lat=40.7580&dest_lon=-73.9855"
```

---

## Error Responses

All errors follow FastAPI's default format:

```json
{"detail": "Error description here"}
```

| Status | Meaning | Example |
|---|---|---|
| `200` | Success | Normal response |
| `404` | Resource not found | Vehicle not in live cache |
| `422` | Validation error | Invalid query parameter type |
| `500` | Internal server error | DB connection failed |
| `503` | Service degraded | `/health` when PG or Redis is down |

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
