-- ============================================================
--  UrbanMove — Flink SQL Streaming Job (Phase 2)
--  Reads vehicle telemetry from Kafka, computes 1-minute tumbling
--  window aggregations per road segment, writes back to Kafka.
-- ============================================================

-- Execution settings
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default'    = '2';
SET 'pipeline.name'          = 'UrbanMove-SegmentAggregation';

-- ── Source: vehicle telemetry (simulator emits JSON with schema envelope) ──
CREATE TABLE telemetry (
    vehicle_id      STRING,
    road_segment_id STRING,
    speed_kmh       DOUBLE,
    latitude        DOUBLE,
    longitude       DOUBLE,
    `timestamp`     STRING,
    event_ts        AS TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ssXXX'),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '10' SECOND
) WITH (
    'connector'              = 'kafka',
    'topic'                  = 'urbanmove.vehicle.telemetry',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id'    = 'flink-segment-agg',
    'scan.startup.mode'      = 'latest-offset',
    'format'                 = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors'   = 'true'
);

-- ── Sink: per-segment aggregates ───────────────────────────────────────────
CREATE TABLE segment_aggregates (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    segment_id   STRING,
    vehicle_count BIGINT,
    avg_speed_kmh DOUBLE,
    min_speed_kmh DOUBLE,
    max_speed_kmh DOUBLE
) WITH (
    'connector'              = 'kafka',
    'topic'                  = 'urbanmove.flink.segment_aggregates',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format'                 = 'json',
    'sink.partitioner'       = 'round-robin'
);

-- ── Streaming aggregation: 1-minute tumbling windows per segment ───────────
INSERT INTO segment_aggregates
SELECT
    window_start,
    window_end,
    road_segment_id AS segment_id,
    COUNT(DISTINCT vehicle_id)           AS vehicle_count,
    AVG(speed_kmh)                       AS avg_speed_kmh,
    MIN(speed_kmh)                       AS min_speed_kmh,
    MAX(speed_kmh)                       AS max_speed_kmh
FROM TABLE(
    TUMBLE(TABLE telemetry, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE)
)
WHERE road_segment_id IS NOT NULL
GROUP BY window_start, window_end, road_segment_id;
