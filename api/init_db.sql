-- ============================================================
--  UrbanMove — PostgreSQL Schema Initialisation
--  Runs automatically on first container start.
-- ============================================================

-- Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
-- pg_stat_statements requires shared_preload_libraries — load it safely
DO $$
BEGIN
    CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'pg_stat_statements not loaded (needs shared_preload_libraries) — skipping';
END;
$$;

-- ── Users ─────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS users (
    id            UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    email         VARCHAR(255) UNIQUE NOT NULL,
    username      VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    role          VARCHAR(50)  NOT NULL DEFAULT 'passenger',  -- passenger | driver | operator | admin
    is_active     BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ── Vehicles ──────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS vehicles (
    id            UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    vehicle_id    VARCHAR(20) UNIQUE NOT NULL,          -- e.g. VH-0001
    vehicle_type  VARCHAR(50) NOT NULL,                 -- bus | taxi | bike | scooter | tram
    plate_number  VARCHAR(20),
    capacity      INTEGER     DEFAULT 4,
    status        VARCHAR(50) NOT NULL DEFAULT 'inactive',
    registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Trips ─────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS trips (
    id               UUID          PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id          UUID          REFERENCES users(id) ON DELETE SET NULL,
    vehicle_id       UUID          REFERENCES vehicles(id) ON DELETE SET NULL,
    origin_lat       DECIMAL(10,6),
    origin_lon       DECIMAL(10,6),
    dest_lat         DECIMAL(10,6),
    dest_lon         DECIMAL(10,6),
    start_time       TIMESTAMPTZ,
    end_time         TIMESTAMPTZ,
    distance_km      DECIMAL(8,2),
    duration_min     INTEGER,
    status           VARCHAR(50)   NOT NULL DEFAULT 'requested',  -- requested | active | completed | cancelled
    fare_amount      DECIMAL(8,2),
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- ── Vehicle Telemetry Events ──────────────────────────────────────────────────
-- Receives data from Kafka Connect JDBC Sink (recent events only — partitioned)
-- timestamp stored as TEXT so the JDBC sink connector (schemaless JSON)
-- can write the ISO-8601 string directly via setString().
-- Cast to TIMESTAMPTZ in views / queries using ::TIMESTAMPTZ.
CREATE TABLE IF NOT EXISTS vehicle_events (
    id               BIGSERIAL    NOT NULL,
    vehicle_id       VARCHAR(20)  NOT NULL,
    timestamp        TEXT         NOT NULL,
    latitude         DECIMAL(10,6),
    longitude        DECIMAL(10,6),
    speed_kmh        DECIMAL(6,2),
    heading_degrees  DECIMAL(6,2),
    road_segment_id  VARCHAR(20),
    status           VARCHAR(50),
    passenger_count  INTEGER,
    battery_level    DECIMAL(5,1),
    engine_temp_c    DECIMAL(5,1),
    ingested_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ── Congestion Snapshots ──────────────────────────────────────────────────────
-- Receives data from Kafka Connect JDBC Sink
CREATE TABLE IF NOT EXISTS congestion_snapshots (
    id                BIGSERIAL    PRIMARY KEY,
    segment_id        VARCHAR(20)  NOT NULL,
    timestamp         TEXT         NOT NULL,
    congestion_score  DECIMAL(4,3),
    average_speed_kmh DECIMAL(6,2),
    vehicle_count     INTEGER,
    incident_detected BOOLEAN      NOT NULL DEFAULT FALSE,
    ingested_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ── Route Recommendations ─────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS route_recommendations (
    id                    UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id               UUID         REFERENCES users(id) ON DELETE CASCADE,
    origin_lat            DECIMAL(10,6),
    origin_lon            DECIMAL(10,6),
    dest_lat              DECIMAL(10,6),
    dest_lon              DECIMAL(10,6),
    recommended_route     JSONB,
    estimated_duration_min INTEGER,
    estimated_distance_km DECIMAL(8,2),
    ml_confidence_score   DECIMAL(4,3),
    created_at            TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ── Alerts ───────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts (
    id           UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    alert_type   VARCHAR(100) NOT NULL,  -- congestion | anomaly | incident | maintenance
    severity     VARCHAR(20)  NOT NULL DEFAULT 'info',  -- info | warning | critical
    segment_id   VARCHAR(20),
    vehicle_id   VARCHAR(20),
    message      TEXT,
    payload      JSONB,
    resolved     BOOLEAN     NOT NULL DEFAULT FALSE,
    resolved_at  TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Indexes ──────────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_vehicle_events_vid       ON vehicle_events(vehicle_id);
CREATE INDEX IF NOT EXISTS idx_vehicle_events_ts        ON vehicle_events(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_vehicle_events_segment   ON vehicle_events(road_segment_id);
CREATE INDEX IF NOT EXISTS idx_congestion_segment       ON congestion_snapshots(segment_id);
CREATE INDEX IF NOT EXISTS idx_congestion_ts            ON congestion_snapshots(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_trips_user               ON trips(user_id);
CREATE INDEX IF NOT EXISTS idx_trips_status             ON trips(status);
CREATE INDEX IF NOT EXISTS idx_alerts_type              ON alerts(alert_type);
CREATE INDEX IF NOT EXISTS idx_alerts_created           ON alerts(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_unresolved        ON alerts(resolved) WHERE resolved = FALSE;

-- ── Seed Data ─────────────────────────────────────────────────────────────────
INSERT INTO users (email, username, password_hash, role) VALUES
    ('admin@urbanmove.io',    'admin',     'CHANGE_ME_HASH', 'admin'),
    ('operator@urbanmove.io', 'operator1', 'CHANGE_ME_HASH', 'operator'),
    ('driver@urbanmove.io',   'driver1',   'CHANGE_ME_HASH', 'driver'),
    ('user@urbanmove.io',     'passenger1','CHANGE_ME_HASH', 'passenger')
ON CONFLICT DO NOTHING;

-- Seed 50 vehicles matching simulator vehicle IDs
INSERT INTO vehicles (vehicle_id, vehicle_type, plate_number, capacity, status)
SELECT
    'VH-' || LPAD(i::text, 4, '0'),
    (ARRAY['bus','taxi','bike','scooter','tram'])[ ((i-1) % 5) + 1 ],
    'PLT-' || i,
    CASE
        WHEN (i % 5) = 0 THEN 80   -- tram
        WHEN (i % 5) = 1 THEN 4    -- taxi
        WHEN (i % 5) = 2 THEN 1    -- bike
        WHEN (i % 5) = 3 THEN 1    -- scooter
        ELSE 60                     -- bus
    END,
    'active'
FROM generate_series(1, 50) AS i
ON CONFLICT DO NOTHING;

-- ── Views ─────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW vw_live_fleet AS
SELECT DISTINCT ON (vehicle_id)
    vehicle_id,
    latitude,
    longitude,
    speed_kmh,
    road_segment_id,
    status,
    timestamp::TIMESTAMPTZ AS timestamp
FROM vehicle_events
ORDER BY vehicle_id, timestamp DESC;

CREATE OR REPLACE VIEW vw_congestion_hotspots AS
SELECT
    segment_id,
    AVG(congestion_score)              AS avg_score,
    MAX(congestion_score)              AS max_score,
    COUNT(*)                           AS sample_count,
    MAX(timestamp::TIMESTAMPTZ)        AS last_seen
FROM congestion_snapshots
WHERE timestamp::TIMESTAMPTZ > NOW() - INTERVAL '30 minutes'
GROUP BY segment_id
HAVING AVG(congestion_score) > 0.5
ORDER BY avg_score DESC;
