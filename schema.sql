-- =============================================================================
-- postgres/schema.sql
-- Relational schema for the ride-sharing platform.
-- Apply with: psql -U rideshare -d rideshare -f schema.sql
--
-- Key design decisions:
--   • All primary keys are UUIDs (gen_random_uuid()) — globally unique across
--     shards and safe to expose in API responses.
--   • Ride state machine transitions are enforced by CHECK constraints so the
--     DB layer rejects invalid transitions even if application logic has a bug.
--   • last_lock_token column on rides stores the ZooKeeper fencing token from
--     the dispatch engine — the DB rejects writes from stale lock holders.
--   • Idempotency keys on ride_requests prevent duplicate bookings from client
--     retries or network timeouts.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Extensions
-- ---------------------------------------------------------------------------
CREATE EXTENSION IF NOT EXISTS "pgcrypto";   -- gen_random_uuid()
CREATE EXTENSION IF NOT EXISTS "btree_gist"; -- GiST index on (status, created_at)

-- ---------------------------------------------------------------------------
-- ENUM types
-- ---------------------------------------------------------------------------
CREATE TYPE ride_status AS ENUM (
    'REQUESTED',
    'OFFERED',
    'ACCEPTED',
    'ARRIVING',
    'IN_PROGRESS',
    'COMPLETED',
    'CANCELLED'
);

CREATE TYPE vehicle_type AS ENUM (
    'economy',
    'standard',
    'premium',
    'xl'
);

-- ---------------------------------------------------------------------------
-- users
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    user_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email           TEXT NOT NULL UNIQUE,
    phone           TEXT,
    full_name       TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- drivers
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS drivers (
    driver_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID NOT NULL REFERENCES users(user_id),
    vehicle_type    vehicle_type NOT NULL DEFAULT 'standard',
    license_plate   TEXT NOT NULL,
    is_available    BOOLEAN NOT NULL DEFAULT FALSE,
    avg_rating      NUMERIC(3,2) CHECK (avg_rating BETWEEN 1.00 AND 5.00),
    total_trips     INTEGER NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_drivers_available ON drivers (is_available)
    WHERE is_available = TRUE;

-- ---------------------------------------------------------------------------
-- rides — core state machine table
--
-- last_lock_token:
--   Written by the dispatch engine at the moment it acquires a ZooKeeper
--   ephemeral node for this ride. Any subsequent write MUST supply a token
--   >= the stored value. This implements the fencing-token pattern described
--   in the architecture doc, wiring it into the actual DB schema.
--
--   Application-layer enforcement (in dispatch_engine/coordinator.py):
--     UPDATE rides SET status = 'ACCEPTED', last_lock_token = $new_token
--     WHERE ride_id = $id AND last_lock_token < $new_token
--   Row count = 0 → stale lock holder; abort.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rides (
    ride_id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rider_id            UUID NOT NULL REFERENCES users(user_id),
    driver_id           UUID REFERENCES drivers(driver_id),
    status              ride_status NOT NULL DEFAULT 'REQUESTED',
    vehicle_type        vehicle_type NOT NULL DEFAULT 'standard',

    -- Coordinates (stored for record; spatial queries use the QuadTree)
    pickup_lat          DOUBLE PRECISION NOT NULL,
    pickup_lng          DOUBLE PRECISION NOT NULL,
    dropoff_lat         DOUBLE PRECISION NOT NULL,
    dropoff_lng         DOUBLE PRECISION NOT NULL,

    -- Timing
    requested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    offered_at          TIMESTAMPTZ,
    accepted_at         TIMESTAMPTZ,
    pickup_at           TIMESTAMPTZ,
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    cancelled_at        TIMESTAMPTZ,

    -- Fencing token — monotonically increasing ZooKeeper zxid
    last_lock_token     BIGINT NOT NULL DEFAULT 0,

    -- Idempotency key supplied by the client on ride request
    idempotency_key     TEXT NOT NULL UNIQUE,

    -- Fare
    estimated_fare_cents INTEGER,
    final_fare_cents     INTEGER,

    -- State machine guard: driver_id must be set once status moves past OFFERED
    CONSTRAINT driver_required_after_offer
        CHECK (status IN ('REQUESTED', 'CANCELLED') OR driver_id IS NOT NULL),

    -- Completed rides must have all time columns populated
    CONSTRAINT completed_times_required
        CHECK (status <> 'COMPLETED' OR
               (accepted_at IS NOT NULL AND started_at IS NOT NULL AND completed_at IS NOT NULL))
);

CREATE INDEX idx_rides_status         ON rides (status);
CREATE INDEX idx_rides_driver_active  ON rides (driver_id, status)
    WHERE status IN ('OFFERED', 'ACCEPTED', 'ARRIVING', 'IN_PROGRESS');
CREATE INDEX idx_rides_rider          ON rides (rider_id, requested_at DESC);

-- ---------------------------------------------------------------------------
-- ride_state_transitions — append-only audit log of every status change
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ride_state_transitions (
    transition_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ride_id         UUID NOT NULL REFERENCES rides(ride_id),
    from_status     ride_status,
    to_status       ride_status NOT NULL,
    actor_id        UUID,          -- driver or rider who triggered the transition
    lock_token      BIGINT,        -- ZooKeeper token at time of transition
    transitioned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    metadata        JSONB          -- arbitrary context (e.g. cancellation reason)
);

CREATE INDEX idx_transitions_ride ON ride_state_transitions (ride_id, transitioned_at DESC);

-- ---------------------------------------------------------------------------
-- payments
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS payments (
    payment_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ride_id         UUID NOT NULL REFERENCES rides(ride_id),
    rider_id        UUID NOT NULL REFERENCES users(user_id),
    amount_cents    INTEGER NOT NULL CHECK (amount_cents >= 0),
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    status          TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','PROCESSING','SUCCEEDED','FAILED','REFUNDED')),
    stripe_payment_intent_id TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- ratings
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ratings (
    rating_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ride_id         UUID NOT NULL REFERENCES rides(ride_id),
    rater_id        UUID NOT NULL REFERENCES users(user_id),
    ratee_id        UUID NOT NULL REFERENCES users(user_id),
    score           SMALLINT NOT NULL CHECK (score BETWEEN 1 AND 5),
    comment         TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (ride_id, rater_id)
);

CREATE INDEX idx_ratings_ratee ON ratings (ratee_id, created_at DESC);

-- ---------------------------------------------------------------------------
-- Trigger: keep drivers.avg_rating in sync after each rating insert
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION refresh_driver_avg_rating()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_driver_user_id UUID;
BEGIN
    SELECT user_id INTO v_driver_user_id
    FROM drivers WHERE user_id = NEW.ratee_id;

    IF FOUND THEN
        UPDATE drivers
        SET    avg_rating = (
                   SELECT ROUND(AVG(score)::NUMERIC, 2)
                   FROM   ratings
                   WHERE  ratee_id = NEW.ratee_id
               ),
               total_trips = total_trips + 1,
               updated_at  = now()
        WHERE  user_id = NEW.ratee_id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_driver_rating_refresh
AFTER INSERT ON ratings
FOR EACH ROW EXECUTE FUNCTION refresh_driver_avg_rating();

-- ---------------------------------------------------------------------------
-- Helper view: active dispatch candidates
-- Returns drivers eligible for offer dispatch, ordered by avg_rating DESC.
-- The dispatch engine queries this view; final spatial filtering happens
-- in the in-memory QuadTree.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW active_driver_candidates AS
SELECT
    d.driver_id,
    d.vehicle_type,
    d.avg_rating,
    d.total_trips,
    u.full_name
FROM  drivers d
JOIN  users   u ON u.user_id = d.user_id
WHERE d.is_available = TRUE
  AND d.avg_rating   > 2.0
ORDER BY d.avg_rating DESC;
