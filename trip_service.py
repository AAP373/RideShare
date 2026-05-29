"""
services/trip-service/trip_service.py

Ride lifecycle state machine.

Enforces deterministic state transitions for every ride. Each transition:
  1. Validates the incoming state is the correct predecessor.
  2. Applies a geographic constraint where required (e.g. driver within 50m of pickup).
  3. Executes a CAS UPDATE with the fencing token guard.
  4. Appends a row to ride_state_transitions for auditing.
  5. Publishes a Kafka event for downstream consumers (payments, ratings, analytics).

State machine:
  NONE → REQUESTED → OFFERED → ACCEPTED → ARRIVING → IN_PROGRESS → COMPLETED
                                    ↓ (timeout / decline)
                                 REQUESTED (re-queued)
  Any state → CANCELLED
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum
from typing import Optional

import asyncpg
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, status
from opentelemetry import trace
from pydantic import BaseModel

log    = logging.getLogger(__name__)
tracer = trace.get_tracer("trip-service")


# ---------------------------------------------------------------------------
# State machine definition
# ---------------------------------------------------------------------------
class RideStatus(str, Enum):
    REQUESTED   = "REQUESTED"
    OFFERED     = "OFFERED"
    ACCEPTED    = "ACCEPTED"
    ARRIVING    = "ARRIVING"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED   = "COMPLETED"
    CANCELLED   = "CANCELLED"


# Valid predecessor for each target state.
# A transition is only allowed if the current DB status matches the expected predecessor.
VALID_PREDECESSORS: dict[RideStatus, set[RideStatus]] = {
    RideStatus.OFFERED:     {RideStatus.REQUESTED},
    RideStatus.ACCEPTED:    {RideStatus.OFFERED},
    RideStatus.ARRIVING:    {RideStatus.ACCEPTED},
    RideStatus.IN_PROGRESS: {RideStatus.ARRIVING},
    RideStatus.COMPLETED:   {RideStatus.IN_PROGRESS},
    RideStatus.CANCELLED:   {RideStatus.REQUESTED, RideStatus.OFFERED,
                              RideStatus.ACCEPTED, RideStatus.ARRIVING},
}

# Kafka topic for each terminal or milestone state
STATE_KAFKA_TOPIC: dict[RideStatus, str] = {
    RideStatus.OFFERED:     "ride_offers",
    RideStatus.ACCEPTED:    "ride_matches",
    RideStatus.ARRIVING:    "driver_status_events",
    RideStatus.IN_PROGRESS: "ride_status_events",
    RideStatus.COMPLETED:   "payment_events",
    RideStatus.CANCELLED:   "ride_status_events",
}

# Geographic proximity requirement (metres) for certain transitions
GEO_CONSTRAINTS: dict[RideStatus, float] = {
    RideStatus.IN_PROGRESS: 50.0,  # driver must be within 50m of pickup pin
}


# ---------------------------------------------------------------------------
# Request/response models
# ---------------------------------------------------------------------------
class TransitionRequest(BaseModel):
    ride_id:         str
    to_status:       RideStatus
    actor_id:        str              # driver_id or rider_id triggering the transition
    fencing_token:   int              # ZooKeeper/Redlock fencing token
    driver_lat:      Optional[float]  # required for IN_PROGRESS transition
    driver_lng:      Optional[float]
    cancellation_reason: Optional[str]


class TransitionResponse(BaseModel):
    ride_id:    str
    new_status: RideStatus
    message:    str


# ---------------------------------------------------------------------------
# Trip Service
# ---------------------------------------------------------------------------
app = FastAPI(title="Trip Service")


class TripService:
    def __init__(self, pg_dsn: str, kafka_bootstrap: str):
        self._pg_dsn         = pg_dsn
        self._kafka_bootstrap = kafka_bootstrap
        self._pool: Optional[asyncpg.Pool]    = None
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self) -> None:
        self._pool     = await asyncpg.create_pool(self._pg_dsn, min_size=4, max_size=20)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._kafka_bootstrap,
            enable_idempotence=True,
            acks="all",
        )
        await self._producer.start()

    async def transition(self, req: TransitionRequest) -> TransitionResponse:
        """
        Execute a state machine transition with full validation.
        """
        with tracer.start_as_current_span("trip.transition") as span:
            span.set_attribute("ride_id",   req.ride_id)
            span.set_attribute("to_status", req.to_status)

            valid_predecessors = VALID_PREDECESSORS.get(req.to_status, set())

            # ----------------------------------------------------------------
            # Geographic constraint check (before DB write)
            # ----------------------------------------------------------------
            if req.to_status in GEO_CONSTRAINTS:
                await self._check_geo_constraint(req)

            # ----------------------------------------------------------------
            # CAS UPDATE — atomic state transition with fencing token guard
            # ----------------------------------------------------------------
            async with self._pool.acquire() as conn:
                # Build the SET clause for this specific transition
                extra_sets = self._extra_set_clauses(req.to_status)
                predecessor_list = ", ".join(f"'{p}'" for p in valid_predecessors)

                sql = f"""
                    UPDATE rides
                    SET    status           = $1,
                           last_lock_token = $2
                           {extra_sets}
                    WHERE  ride_id          = $3
                      AND  status           IN ({predecessor_list})
                      AND  last_lock_token  < $2
                    RETURNING ride_id, status
                """
                row = await conn.fetchrow(sql, req.to_status, req.fencing_token, req.ride_id)

                if row is None:
                    # Could be: wrong predecessor state, stale fencing token, or ride not found
                    current = await conn.fetchrow(
                        "SELECT status, last_lock_token FROM rides WHERE ride_id = $1",
                        req.ride_id,
                    )
                    if current is None:
                        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ride not found")
                    if current["last_lock_token"] >= req.fencing_token:
                        raise HTTPException(
                            status.HTTP_409_CONFLICT,
                            f"Stale fencing token {req.fencing_token} "
                            f"(current: {current['last_lock_token']})",
                        )
                    raise HTTPException(
                        status.HTTP_409_CONFLICT,
                        f"Invalid transition to {req.to_status} "
                        f"from current state {current['status']}",
                    )

                # ----------------------------------------------------------------
                # Audit log
                # ----------------------------------------------------------------
                await conn.execute(
                    """
                    INSERT INTO ride_state_transitions
                        (ride_id, to_status, actor_id, lock_token, metadata)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    req.ride_id,
                    req.to_status,
                    req.actor_id,
                    req.fencing_token,
                    {"cancellation_reason": req.cancellation_reason}
                    if req.cancellation_reason else None,
                )

            # ----------------------------------------------------------------
            # Post-transition side effects
            # ----------------------------------------------------------------
            await self._publish_event(req)

            if req.to_status == RideStatus.COMPLETED:
                await self._trigger_post_ride_tasks(req.ride_id)

            return TransitionResponse(
                ride_id=req.ride_id,
                new_status=req.to_status,
                message=f"Ride {req.ride_id} transitioned to {req.to_status}",
            )

    def _extra_set_clauses(self, to_status: RideStatus) -> str:
        """Return additional SET clauses for timestamp columns specific to each transition."""
        clauses = {
            RideStatus.OFFERED:     ", offered_at = now()",
            RideStatus.ACCEPTED:    ", accepted_at = now()",
            RideStatus.IN_PROGRESS: ", started_at = now()",
            RideStatus.COMPLETED:   ", completed_at = now()",
            RideStatus.CANCELLED:   ", cancelled_at = now()",
        }
        return clauses.get(to_status, "")

    async def _check_geo_constraint(self, req: TransitionRequest) -> None:
        """
        For IN_PROGRESS transitions, verify the driver is within 50m of the pickup pin.
        Raises HTTPException if the constraint is violated.
        """
        if req.driver_lat is None or req.driver_lng is None:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "driver_lat and driver_lng required for IN_PROGRESS transition",
            )

        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT pickup_lat, pickup_lng FROM rides WHERE ride_id = $1",
                req.ride_id,
            )
            if row is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "Ride not found")

        # Haversine approximation for short distances (< 1km): Euclidean in degrees × R
        dlat  = (req.driver_lat - row["pickup_lat"]) * 111_320
        dlng  = (req.driver_lng - row["pickup_lng"]) * 111_320 * 0.7660  # cos(40°) approx
        dist  = (dlat**2 + dlng**2) ** 0.5

        threshold = GEO_CONSTRAINTS[RideStatus.IN_PROGRESS]
        if dist > threshold:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                f"Driver is {dist:.1f}m from pickup pin (required: < {threshold}m). "
                "Trip cannot be started until driver is at the pickup location.",
            )

    async def _publish_event(self, req: TransitionRequest) -> None:
        topic = STATE_KAFKA_TOPIC.get(req.to_status)
        if not topic or not self._producer:
            return

        import json
        await self._producer.send(
            topic,
            key=req.ride_id.encode(),
            value=json.dumps({
                "event":    f"RIDE_{req.to_status}",
                "ride_id":  req.ride_id,
                "actor_id": req.actor_id,
                "status":   req.to_status,
            }).encode(),
        )

    async def _trigger_post_ride_tasks(self, ride_id: str) -> None:
        """
        On COMPLETED, fire async tasks for billing and analytics.
        In production these are separate Kafka consumers; here we publish events.
        """
        import json
        for topic in ("payment_events", "rating_events"):
            await self._producer.send(
                topic,
                key=ride_id.encode(),
                value=json.dumps({"event": "RIDE_COMPLETED", "ride_id": ride_id}).encode(),
            )
        log.info("Post-ride tasks triggered for ride=%s", ride_id)
