"""
UrbanMove — REST API (Phase 2)

FastAPI service exposing PostgreSQL and Redis data via HTTP.
Auto-initialises the database schema on first startup.

Authentication: AWS Cognito JWT (Bearer token)
  - Public endpoints: /health  (liveness probe only)
  - passenger+:       /fleet/live, /fleet/vehicle/{id},
                      /congestion/hotspots, /route/recommend
  - driver+:          /fleet/history/{id}
  - operator+:        /congestion/segment/{id}, /stats/overview,
                      /alerts/recent, /alerts/summary
"""
import json
import logging
import os
import time
from contextlib import contextmanager

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
import psycopg2
import psycopg2.extras
import redis

from auth import get_current_user, require_role, _get_jwks, AUTH_DISABLED

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("urbanmove.api")

DB_HOST        = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT        = int(os.getenv("POSTGRES_PORT", "5432"))
DB_USER        = os.getenv("POSTGRES_USER", "urbanmove")
DB_PASS        = os.getenv("POSTGRES_PASSWORD", "urbanmove")
DB_NAME        = os.getenv("POSTGRES_DB", "urbanmove_db")
REDIS_HOST     = os.getenv("REDIS_HOST", "redis")
REDIS_PORT     = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None

# ROOT_PATH is set to "/urbanmove" in production (ECS env var).
# Tells FastAPI its external prefix so OpenAPI docs + redirects are correct.
ROOT_PATH = os.getenv("ROOT_PATH", "")

INIT_SQL_PATH = os.path.join(os.path.dirname(__file__), "init_db.sql")

app = FastAPI(
    title="UrbanMove API",
    version="2.0",
    root_path=ROOT_PATH,
    description=(
        "Smart Mobility Platform — Real-time fleet, congestion, and alerts API.\n\n"
        "**Authentication:** Obtain a JWT from AWS Cognito and pass it as:\n"
        "`Authorization: Bearer <token>`\n\n"
        "**Roles:** passenger → driver → operator → admin"
    ),
)


# ── Path-prefix stripping middleware ──────────────────────────────────────────
# The ALB forwards requests as-is (no path rewriting), so a request to
# https://project.shanmu.me/urbanmove/health arrives at the container
# as GET /urbanmove/health. This middleware strips the ROOT_PATH prefix
# before FastAPI's router runs, so the existing route handlers (/health,
# /fleet/live, etc.) continue to work without any changes.
# The ALB & ECS health checks hit /health directly — they are unaffected
# because "/health" does not start with "/urbanmove".
@app.middleware("http")
async def strip_root_path_prefix(request: Request, call_next):
    if ROOT_PATH and request.url.path.startswith(ROOT_PATH):
        stripped = request.url.path[len(ROOT_PATH):]
        request.scope["path"] = stripped if stripped else "/"
        request.scope["raw_path"] = request.scope["path"].encode()
    return await call_next(request)


# ── Startup ───────────────────────────────────────────────────────────────────

def _init_db_with_retry(max_retries: int = 10, delay: int = 5):
    """Run init SQL on startup; retry until RDS is reachable."""
    if not os.path.exists(INIT_SQL_PATH):
        logger.warning("No init_db.sql found — skipping schema init")
        return
    sql = open(INIT_SQL_PATH).read()
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=DB_HOST, port=DB_PORT, user=DB_USER,
                password=DB_PASS, dbname=DB_NAME, connect_timeout=10,
            )
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.close()
            logger.info("Database schema initialised successfully")
            return
        except Exception as exc:
            logger.warning("DB init attempt %d/%d failed: %s", attempt, max_retries, exc)
            if attempt < max_retries:
                time.sleep(delay)
    logger.error("Could not initialise database after %d attempts", max_retries)


@app.on_event("startup")
def startup_event():
    _init_db_with_retry()
    # Pre-warm the JWKS cache so the first authenticated request is fast
    if not AUTH_DISABLED:
        _get_jwks()
        logger.info("Cognito JWKS pre-loaded")
    else:
        logger.warning("API_AUTH_DISABLED=true — authentication is OFF (dev mode)")


# ── DB / Cache helpers ────────────────────────────────────────────────────────

@contextmanager
def pg_conn():
    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER,
        password=DB_PASS, dbname=DB_NAME,
    )
    try:
        yield conn
    finally:
        conn.close()


def rds() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT,
        password=REDIS_PASSWORD, decode_responses=True,
    )


def to_serialisable(value):
    """Cast DB values that JSON can't handle natively."""
    from decimal import Decimal
    from datetime import datetime, date
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def rows_to_dicts(rows):
    return [{k: to_serialisable(v) for k, v in dict(r).items()} for r in rows]


# ── Health — PUBLIC ───────────────────────────────────────────────────────────
@app.get(
    "/health",
    summary="Health check",
    description="Public. Returns PostgreSQL and Redis connectivity status.",
    tags=["System"],
)
def health():
    checks = {}
    try:
        with pg_conn() as c:
            c.cursor().execute("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as e:
        checks["postgres"] = f"fail: {e}"
    try:
        rds().ping()
        checks["redis"] = "ok"
    except Exception as e:
        checks["redis"] = f"fail: {e}"
    status = "ok" if all(v == "ok" for v in checks.values()) else "degraded"
    return JSONResponse({"status": status, "checks": checks},
                        status_code=200 if status == "ok" else 503)


# ── Stats — operator+ ─────────────────────────────────────────────────────────
@app.get(
    "/stats/overview",
    summary="Platform overview metrics",
    description="Requires **operator** role or above.",
    tags=["Stats"],
)
def stats_overview(user=Depends(require_role("operator"))):
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT COUNT(*) AS total_events FROM vehicle_events")
        ev = cur.fetchone()
        cur.execute("SELECT COUNT(*) AS total_snapshots FROM congestion_snapshots")
        sn = cur.fetchone()
        cur.execute("""
            SELECT COUNT(DISTINCT vehicle_id) AS active_vehicles
            FROM vehicle_events
            WHERE timestamp::timestamptz > NOW() - INTERVAL '5 minutes'
        """)
        av = cur.fetchone()
        cur.execute("""
            SELECT COUNT(*) AS alerts_last_hour
            FROM alerts WHERE created_at > NOW() - INTERVAL '1 hour'
        """)
        al = cur.fetchone()
        cur.execute("SELECT COUNT(*) AS hotspots FROM vw_congestion_hotspots")
        hs = cur.fetchone()
    live_keys = len(rds().keys("fleet:live:*"))
    return {
        **{k: to_serialisable(v) for k, v in {**ev, **sn, **av, **al, **hs}.items()},
        "live_cache_size": live_keys,
        "requested_by": user.get("email", user.get("sub")),
    }


# ── Fleet — mixed access ──────────────────────────────────────────────────────
@app.get(
    "/fleet/live",
    summary="All live vehicles",
    description="Requires **passenger** role or above. Returns all vehicles currently in the Redis live cache.",
    tags=["Fleet"],
)
def fleet_live(limit: int = Query(100, ge=1, le=500), user=Depends(require_role("passenger"))):
    r = rds()
    keys = r.keys("fleet:live:*")[:limit]
    vehicles = []
    for k in keys:
        data = r.get(k)
        if data:
            vehicles.append(json.loads(data))
    return {"count": len(vehicles), "vehicles": vehicles}


@app.get(
    "/fleet/vehicle/{vehicle_id}",
    summary="Single vehicle live state",
    description="Requires **passenger** role or above.",
    tags=["Fleet"],
)
def vehicle_detail(vehicle_id: str, user=Depends(require_role("passenger"))):
    data = rds().get(f"fleet:live:{vehicle_id}")
    if not data:
        raise HTTPException(404, f"Vehicle {vehicle_id} not in live cache")
    return json.loads(data)


@app.get(
    "/fleet/history/{vehicle_id}",
    summary="Vehicle telemetry history",
    description="Requires **driver** role or above.",
    tags=["Fleet"],
)
def vehicle_history(
    vehicle_id: str,
    limit: int = Query(50, ge=1, le=500),
    user=Depends(require_role("driver")),
):
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT vehicle_id, timestamp, latitude, longitude, speed_kmh,
                   road_segment_id, status, battery_level, engine_temp_c
            FROM vehicle_events
            WHERE vehicle_id = %s
            ORDER BY timestamp DESC
            LIMIT %s
        """, (vehicle_id, limit))
        rows = cur.fetchall()
    return {"vehicle_id": vehicle_id, "count": len(rows), "events": rows_to_dicts(rows)}


# ── Congestion — mixed access ─────────────────────────────────────────────────
@app.get(
    "/congestion/hotspots",
    summary="High-congestion road segments",
    description="Requires **passenger** role or above. Returns segments with avg congestion score > 0.5.",
    tags=["Congestion"],
)
def congestion_hotspots(user=Depends(require_role("passenger"))):
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM vw_congestion_hotspots LIMIT 50")
        rows = cur.fetchall()
    return {"count": len(rows), "hotspots": rows_to_dicts(rows)}


@app.get(
    "/congestion/segment/{segment_id}",
    summary="Congestion timeline for a segment",
    description="Requires **operator** role or above.",
    tags=["Congestion"],
)
def congestion_segment(
    segment_id: str,
    limit: int = Query(100, ge=1, le=500),
    user=Depends(require_role("operator")),
):
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT segment_id, timestamp, congestion_score, average_speed_kmh,
                   vehicle_count, incident_detected
            FROM congestion_snapshots
            WHERE segment_id = %s
            ORDER BY timestamp DESC
            LIMIT %s
        """, (segment_id, limit))
        rows = cur.fetchall()
    return {"segment_id": segment_id, "count": len(rows), "snapshots": rows_to_dicts(rows)}


# ── Alerts — operator+ ────────────────────────────────────────────────────────
@app.get(
    "/alerts/recent",
    summary="Recent unresolved alerts",
    description="Requires **operator** role or above.",
    tags=["Alerts"],
)
def alerts_recent(
    limit: int = Query(50, ge=1, le=500),
    severity: str = Query(None, pattern="^(info|warning|critical)$"),
    user=Depends(require_role("operator")),
):
    sql = """
        SELECT id, alert_type, severity, segment_id, vehicle_id,
               message, resolved, created_at
        FROM alerts
    """
    params = []
    if severity:
        sql += " WHERE severity = %s"
        params.append(severity)
    sql += " ORDER BY created_at DESC LIMIT %s"
    params.append(limit)
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(sql, params)
        rows = cur.fetchall()
    return {"count": len(rows), "alerts": rows_to_dicts(rows)}


@app.get(
    "/alerts/summary",
    summary="Alert type/severity breakdown (last hour)",
    description="Requires **operator** role or above.",
    tags=["Alerts"],
)
def alerts_summary(user=Depends(require_role("operator"))):
    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT alert_type, severity, COUNT(*) AS count
            FROM alerts
            WHERE created_at > NOW() - INTERVAL '1 hour'
            GROUP BY alert_type, severity
            ORDER BY count DESC
        """)
        rows = cur.fetchall()
    return {"window": "1h", "groups": rows_to_dicts(rows)}


# ── Route Recommendation — passenger+ ────────────────────────────────────────
@app.post(
    "/route/recommend",
    summary="Intelligent route recommendation",
    description=(
        "Requires **passenger** role or above.\n\n"
        "Returns estimated route duration and segments to avoid based on "
        "live congestion data."
    ),
    tags=["Routing"],
)
def route_recommend(
    origin_lat: float,
    origin_lon: float,
    dest_lat: float,
    dest_lon: float,
    user=Depends(require_role("passenger")),
):
    import math
    dist_km = math.sqrt(
        (dest_lat - origin_lat) ** 2 + (dest_lon - origin_lon) ** 2
    ) * 111.0

    with pg_conn() as c:
        cur = c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT segment_id, avg_score
            FROM vw_congestion_hotspots
            WHERE avg_score > 0.7 LIMIT 10
        """)
        avoid = cur.fetchall()

    estimated_speed_kmh = 35.0 if len(avoid) > 5 else 45.0
    est_min = max(1, int((dist_km / estimated_speed_kmh) * 60))

    return {
        "origin":                {"lat": origin_lat, "lon": origin_lon},
        "dest":                  {"lat": dest_lat,   "lon": dest_lon},
        "distance_km":           round(dist_km, 2),
        "estimated_duration_min": est_min,
        "avoid_segments":        rows_to_dicts(avoid),
        "confidence":            0.85,
        "requested_by":          user.get("email", user.get("sub")),
    }
