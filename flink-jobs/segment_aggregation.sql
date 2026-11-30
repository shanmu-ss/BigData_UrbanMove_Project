-- ============================================================
--  UrbanMove — Flink SQL Streaming Job
--  Reads vehicle telemetry from Kafka (schema-envelope JSON),
--  computes 1-minute tumbling window aggregations per road
--  segment, and writes results back to Kafka.
--
--  Topic routing:
--    SOURCE  urbanmove.vehicle.telemetry  (simulator → kafka)
--    SINK    urbanmove.congestion         (Flink analytics stream)
--
--  NOTE: congestion_snapshots (DB) is populated separately via:
--    urbanmove.traffic.events → jdbc-sink-congestion → congestion_snapshots
--  The Flink sink (urbanmove.congestion) is a real-time analytics
--  stream that can be consumed by dashboards / other services.
-- ============================================================

-- Execution settings
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default'    = '2';
SET 'pipeline.name'          = 'UrbanMove-SegmentAggregation';

-- ── Source: vehicle telemetry ──────────────────────────────────────────────
-- The simulator wraps every message in a Kafka Connect schema envelope:
--   { "schema": { ... }, "payload": { "vehicle_id": "VH-0001", ... } }
-- We declare the table with a single 'payload' ROW field to unwrap the
-- envelope. Processing-time windows are used to avoid watermark complexity
-- and to be resilient to any clock skew in the containerised environment.
CREATE TABLE telemetry_raw (
    payload ROW<
        vehicle_id      STRING,
        road_segment_id STRING,
        speed_kmh       DOUBLE,
        latitude        DOUBLE,
        longitude       DOUBLE,
        `timestamp`     STRING,
        status          STRING,
        battery_level   DOUBLE,
        engine_temp_c   DOUBLE
    >,
    -- processing-time attribute (assigned by Flink at ingest time)
    proc_time AS PROCTIME()
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'urbanmove.vehicle.telemetry',
    -- ECS Service Connect exposes Kafka on port 9092 (not 29092 which is
    -- the EXTERNAL listener used only in local Docker Compose).
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'flink-segment-agg',
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.fail-on-missing-field'   = 'false',
    'json.ignore-parse-errors'     = 'true'
);

-- ── Sink: per-segment window aggregates ────────────────────────────────────
-- Writes to 'urbanmove.congestion' — the Flink analytics stream.
-- Fields are aligned with the segment_aggregates analytics schema.
CREATE TABLE segment_aggregates (
    window_start  TIMESTAMP(3),
    window_end    TIMESTAMP(3),
    segment_id    STRING,
    vehicle_count BIGINT,
    avg_speed_kmh DOUBLE,
    min_speed_kmh DOUBLE,
    max_speed_kmh DOUBLE
) WITH (
    'connector'              = 'kafka',
    'topic'                  = 'urbanmove.congestion',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format'                 = 'json',
    'sink.partitioner'       = 'round-robin'
);

-- ── Streaming aggregation: 1-minute tumbling windows per segment ───────────
-- Uses processing time so the job starts immediately without waiting for
-- watermarks. payload.* accesses the nested fields from the schema envelope.
INSERT INTO segment_aggregates
SELECT
    window_start,
    window_end,
    payload.road_segment_id                AS segment_id,
    COUNT(DISTINCT payload.vehicle_id)     AS vehicle_count,
    ROUND(AVG(payload.speed_kmh), 2)       AS avg_speed_kmh,
    ROUND(MIN(payload.speed_kmh), 2)       AS min_speed_kmh,
    ROUND(MAX(payload.speed_kmh), 2)       AS max_speed_kmh
FROM TABLE(
    TUMBLE(TABLE telemetry_raw, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE)
)
WHERE payload.road_segment_id IS NOT NULL
GROUP BY window_start, window_end, payload.road_segment_id;
