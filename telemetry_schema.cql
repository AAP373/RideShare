-- =============================================================================
-- scylladb/telemetry_schema.cql
-- ScyllaDB schema for persistent driver trajectory storage.
-- Apply with: cqlsh -f telemetry_schema.cql
--
-- Design principles:
--   • Query-driven modelling: schema is shaped around the two read patterns:
--       1. "Give me driver D's trajectory for day X" → partition by (driver_id, bucket_date)
--       2. "Give me the last N pings for driver D"   → clustering DESC on timestamp
--   • Partition size kept < 10 MB by using a daily bucket_date as part of the key.
--     At 4s/ping × 86400s/day = 21,600 rows/driver/day × ~100 bytes = ~2.1 MB. Safe.
--   • TimeWindowCompactionStrategy (TWCS) with 1-day windows eliminates write
--     amplification for purely chronological append workloads.
--   • NetworkTopologyStrategy with RF=3 per datacenter for multi-AZ durability.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Keyspace
-- ---------------------------------------------------------------------------
CREATE KEYSPACE IF NOT EXISTS capstone_telemetry
WITH replication = {
    'class'              : 'NetworkTopologyStrategy',
    'us-east-1'          : 3
}
AND durable_writes = true;

USE capstone_telemetry;

-- ---------------------------------------------------------------------------
-- driver_trajectory
--
-- Partition key : (driver_id, bucket_date)
--   One partition per driver per calendar day. Keeps partitions bounded and
--   allows efficient single-day full-trajectory fetches without cross-partition
--   scatter-gather.
--
-- Clustering key: timestamp DESC
--   Rows stored pre-sorted newest-first. Queries for "last N pings" read from
--   the head of the partition without scanning the full day.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS driver_trajectory (
    driver_id       uuid,
    bucket_date     date,                -- 'YYYY-MM-DD'; new partition each day
    timestamp       timestamp,           -- wall-clock time of the GPS fix
    latitude        double,
    longitude       double,
    speed_kph       float,
    bearing         float,
    accuracy_metres float,
    trip_id         uuid,                -- null when driver is not on an active trip
    PRIMARY KEY ((driver_id, bucket_date), timestamp)
)
WITH CLUSTERING ORDER BY (timestamp DESC)
AND  compaction = {
    'class'                   : 'TimeWindowCompactionStrategy',
    'compaction_window_unit'  : 'DAYS',
    'compaction_window_size'  : 1          -- one SSTable window per calendar day
}
AND  gc_grace_seconds = 86400             -- 1-day tombstone grace (matches window size)
AND  default_time_to_live = 7776000       -- auto-expire raw pings after 90 days
AND  comment = 'Raw GPS trajectory log. One partition per driver per day.';

-- ---------------------------------------------------------------------------
-- driver_last_position
--
-- A separate table (not a materialized view) for the hot "where is driver D
-- right now?" read path. The dispatch engine reads this when the in-memory
-- QuadTree has a cache miss (e.g. after a node restart before replay completes).
--
-- Single-row partition: always overwrite with the latest ping.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS driver_last_position (
    driver_id       uuid PRIMARY KEY,
    timestamp       timestamp,
    latitude        double,
    longitude       double,
    speed_kph       float,
    bearing         float,
    is_available    boolean,
    trip_id         uuid
)
WITH  default_time_to_live = 300          -- auto-expire if driver goes silent for 5 min
AND   comment = 'Hot cache: most recent GPS fix per driver. Updated on every ping.';

-- ---------------------------------------------------------------------------
-- trip_trajectory_summary
--
-- Pre-aggregated per-trip polyline. Written once when a trip reaches COMPLETED.
-- Used by the analytics pipeline and for rider receipt map display.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trip_trajectory_summary (
    trip_id         uuid,
    driver_id       uuid,
    bucket_date     date,
    segment_index   int,                  -- ordering for multi-row polylines
    encoded_polyline text,                -- Google Encoded Polyline format
    distance_metres double,
    duration_seconds int,
    PRIMARY KEY ((trip_id), segment_index)
)
WITH CLUSTERING ORDER BY (segment_index ASC)
AND  compaction = {
    'class'                   : 'TimeWindowCompactionStrategy',
    'compaction_window_unit'  : 'DAYS',
    'compaction_window_size'  : 7
}
AND  gc_grace_seconds = 604800
AND  comment = 'Post-trip encoded polyline segments for receipt and analytics.';

-- ---------------------------------------------------------------------------
-- Prepared statement examples (for application reference)
-- ---------------------------------------------------------------------------

-- Insert a telemetry ping (batch with driver_last_position for atomicity)
-- INSERT INTO driver_trajectory
--     (driver_id, bucket_date, timestamp, latitude, longitude, speed_kph, bearing, accuracy_metres, trip_id)
--     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);

-- Fetch last 100 pings for a driver today (newest first, already sorted)
-- SELECT timestamp, latitude, longitude, speed_kph, bearing
-- FROM   driver_trajectory
-- WHERE  driver_id   = ?
--   AND  bucket_date = ?
-- LIMIT  100;

-- Fetch full-day trajectory for analytics export
-- SELECT timestamp, latitude, longitude, speed_kph, bearing, trip_id
-- FROM   driver_trajectory
-- WHERE  driver_id   = ?
--   AND  bucket_date = ?;
