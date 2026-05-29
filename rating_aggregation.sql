-- =============================================================================
-- streaming/flink-jobs/rating_aggregation.sql
-- Apache Flink SQL: sliding-window driver rating aggregation.
--
-- Fix vs original blueprint:
--   Original prose said "sliding window of 30 seconds" but the SQL used
--   TUMBLE (non-overlapping, fixed-size windows). TUMBLE is appropriate for
--   discrete time buckets (e.g. hourly billing summaries). For a continuously
--   updated rolling average that catches quality drops quickly, we need HOP
--   (sliding window): slide every 5 minutes, aggregate over the last 30 minutes.
--   This means a driver's rating is re-evaluated every 5 minutes against the
--   last half-hour of rides — much more responsive than a 30-minute TUMBLE.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Source: incoming ride rating events from Kafka
-- ---------------------------------------------------------------------------
CREATE TEMPORARY TABLE driver_ratings (
    driver_id   STRING,
    ride_id     STRING,
    score       DOUBLE,
    event_time  TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'rating_events',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'properties.group.id'           = 'flink-rating-aggregator',
    'scan.startup.mode'             = 'latest-offset',
    'format'                        = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

-- ---------------------------------------------------------------------------
-- Source: driver_positions for anomaly detection (stale GPS, excessive speed)
-- ---------------------------------------------------------------------------
CREATE TEMPORARY TABLE driver_positions (
    driver_id   STRING,
    latitude    DOUBLE,
    longitude   DOUBLE,
    speed_kph   FLOAT,
    bearing     FLOAT,
    event_time  TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'driver_positions',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'properties.group.id'           = 'flink-position-monitor',
    'scan.startup.mode'             = 'latest-offset',
    'format'                        = 'json'
);

-- ---------------------------------------------------------------------------
-- Sink: driver suspension events → WebSocket manager
-- ---------------------------------------------------------------------------
CREATE TEMPORARY TABLE driver_suspensions (
    driver_id   STRING,
    avg_score   DOUBLE,
    ride_count  BIGINT,
    window_start TIMESTAMP(3),
    window_end  TIMESTAMP(3)
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'driver_suspension_events',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'format'                        = 'json'
);

-- ---------------------------------------------------------------------------
-- Sink: rolling metrics → monitoring dashboard (InfluxDB / Prometheus pushgateway)
-- ---------------------------------------------------------------------------
CREATE TEMPORARY TABLE rating_metrics (
    driver_id   STRING,
    avg_score   DOUBLE,
    ride_count  BIGINT,
    window_end  TIMESTAMP(3)
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'driver_rating_metrics',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'format'                        = 'json'
);

-- ---------------------------------------------------------------------------
-- Job 1: Sliding-window rating aggregation → suspension detection
--
-- HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '30' MINUTE):
--   - Window SIZE  = 30 minutes  (how far back we look)
--   - Window SLIDE = 5 minutes   (how often we re-evaluate)
--   - Each event falls into 6 overlapping windows (30 / 5 = 6)
--   - A driver is evaluated fresh every 5 minutes
--
-- Suspension threshold: avg_score < 3.0 over at least 3 rated rides.
-- The minimum ride count prevents a single bad rating from suspending
-- a driver who has just started their shift.
-- ---------------------------------------------------------------------------
INSERT INTO driver_suspensions
SELECT
    driver_id,
    AVG(score)   AS avg_score,
    COUNT(*)     AS ride_count,
    HOP_START(event_time, INTERVAL '5' MINUTE, INTERVAL '30' MINUTE) AS window_start,
    HOP_END(event_time,   INTERVAL '5' MINUTE, INTERVAL '30' MINUTE) AS window_end
FROM   driver_ratings
GROUP BY
    driver_id,
    HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '30' MINUTE)
HAVING
    AVG(score) < 3.0
    AND COUNT(*) >= 3;

-- ---------------------------------------------------------------------------
-- Job 2: Continuous rating metrics (all drivers, not just suspended ones)
-- Published every 5 minutes for the operations dashboard.
-- ---------------------------------------------------------------------------
INSERT INTO rating_metrics
SELECT
    driver_id,
    ROUND(AVG(score), 2)  AS avg_score,
    COUNT(*)              AS ride_count,
    HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '30' MINUTE) AS window_end
FROM   driver_ratings
GROUP BY
    driver_id,
    HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '30' MINUTE);

-- ---------------------------------------------------------------------------
-- Job 3: GPS anomaly detection
-- Flags drivers exceeding 200 km/h (likely GPS glitch or spoofing).
-- Uses a 1-minute TUMBLE here (not sliding) because we want a discrete
-- alert per window, not continuous overlapping alerts.
-- ---------------------------------------------------------------------------
CREATE TEMPORARY TABLE gps_anomalies (
    driver_id     STRING,
    max_speed_kph FLOAT,
    window_end    TIMESTAMP(3)
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'driver_anomaly_events',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'format'                        = 'json'
);

INSERT INTO gps_anomalies
SELECT
    driver_id,
    MAX(speed_kph)  AS max_speed_kph,
    TUMBLE_END(event_time, INTERVAL '1' MINUTE) AS window_end
FROM   driver_positions
GROUP BY
    driver_id,
    TUMBLE(event_time, INTERVAL '1' MINUTE)
HAVING
    MAX(speed_kph) > 200.0;
