"""
services/dispatch-engine/dispatch_engine.py

Core dispatch engine: consumes ride_requests from Kafka, finds candidate
drivers via the in-memory QuadTree, acquires a distributed lock, and
atomically assigns the driver.

Architecture notes:
  - Runs as a horizontally scalable pool of Kafka consumer workers.
  - Each worker shares a reference to the process-local QuadTree proxy.
  - Distributed locking (ZooKeeper/Redlock/Postgres fallback) prevents
    double-assignment when multiple workers evaluate the same driver.
  - State transitions use fencing tokens to reject stale lock holders.
  - 15-second offer countdown implemented via asyncio.wait_for on driver ACK.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from typing import Optional

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from opentelemetry import trace
from opentelemetry.propagate import extract as otel_extract, inject as otel_inject

from coordinator import DispatchLockCoordinator

log    = logging.getLogger(__name__)
tracer = trace.get_tracer("dispatch-engine")

OFFER_TIMEOUT_S      = 15      # driver must accept/decline within 15 seconds
SEARCH_RADIUS_M      = 1_500   # initial driver search radius in metres
MAX_SEARCH_RADIUS_M  = 5_000   # expand up to 5km if initial search is empty
MAX_DISPATCH_RETRIES = 5       # max candidate cycles before marking ride as unserviceable


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------
@dataclass
class RideRequest:
    ride_id:        str
    rider_id:       str
    pickup_lat:     float
    pickup_lng:     float
    dropoff_lat:    float
    dropoff_lng:    float
    vehicle_type:   str
    idempotency_key: str
    trace_context:  dict      # W3C traceparent / tracestate headers


@dataclass
class DriverCandidate:
    driver_id:   str
    distance_m:  float
    avg_rating:  float
    total_trips: int


# ---------------------------------------------------------------------------
# QuadTree proxy (IPC call to the C++ spatial service)
# In production this is a gRPC stub; here we model the interface.
# ---------------------------------------------------------------------------
class QuadTreeProxy:
    async def query_nearby(
        self,
        lat: float,
        lng: float,
        radius_m: float,
        vehicle_type: str,
    ) -> list[DriverCandidate]:
        """
        Returns available drivers sorted by distance ASC, rating DESC.
        Real implementation calls the C++ QuadTree service via gRPC.
        """
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Candidate scoring
# ---------------------------------------------------------------------------
def score_candidate(c: DriverCandidate) -> float:
    """
    Composite score balancing proximity and quality.
    Lower score = higher priority (closest + highest rated wins).

    Formula:
      score = (distance_m / 1000) * 0.7 - (avg_rating / 5.0) * 0.3
    Proximity weighted at 70%; rating at 30%.
    """
    proximity_score = (c.distance_m / 1_000) * 0.7
    rating_score    = (c.avg_rating  / 5.0)  * 0.3
    return proximity_score - rating_score   # lower = better


# ---------------------------------------------------------------------------
# DispatchEngine
# ---------------------------------------------------------------------------
class DispatchEngine:
    def __init__(
        self,
        kafka_bootstrap: str,
        quadtree_proxy:  QuadTreeProxy,
        lock_coordinator: DispatchLockCoordinator,
        pg_dsn:          str,
        ws_push_url:     str,   # WebSocket manager endpoint for offer pushes
    ):
        self._kafka_bootstrap  = kafka_bootstrap
        self._quadtree         = quadtree_proxy
        self._lock_coordinator = lock_coordinator
        self._pg_dsn           = pg_dsn
        self._ws_push_url      = ws_push_url
        self._pg_pool: Optional[asyncpg.Pool] = None

    async def start(self) -> None:
        self._pg_pool = await asyncpg.create_pool(self._pg_dsn, min_size=4, max_size=20)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode(),
        )
        await self._producer.start()

        consumer = AIOKafkaConsumer(
            "ride_requests",
            bootstrap_servers=self._kafka_bootstrap,
            group_id="dispatch-engine",
            value_deserializer=lambda b: json.loads(b.decode()),
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await consumer.start()
        log.info("Dispatch engine consuming from ride_requests topic")

        try:
            async for msg in consumer:
                # Extract OTel trace context from Kafka record headers
                carrier = {k: v.decode() for k, v in msg.headers}
                ctx     = otel_extract(carrier)

                with tracer.start_as_current_span(
                    "dispatch.process_ride_request",
                    context=ctx,
                ) as span:
                    request = RideRequest(**msg.value)
                    span.set_attribute("ride_id", request.ride_id)
                    await self._dispatch(request)

                await consumer.commit()
        finally:
            await consumer.stop()
            await self._producer.stop()

    async def _dispatch(self, request: RideRequest) -> None:
        """
        Main dispatch loop for a single ride request.
        Implements the state machine: REQUESTED → OFFERED → ACCEPTED (or retry).
        """
        radius_m = SEARCH_RADIUS_M

        for attempt in range(MAX_DISPATCH_RETRIES):
            with tracer.start_as_current_span(f"dispatch.attempt.{attempt}"):

                # 1. Spatial search for available candidates
                candidates = await self._quadtree.query_nearby(
                    request.pickup_lat, request.pickup_lng,
                    radius_m, request.vehicle_type,
                )

                if not candidates:
                    if radius_m < MAX_SEARCH_RADIUS_M:
                        radius_m = min(radius_m * 1.5, MAX_SEARCH_RADIUS_M)
                        log.info("No candidates at %.0fm — expanding to %.0fm for ride=%s",
                                 radius_m / 1.5, radius_m, request.ride_id)
                        continue
                    else:
                        await self._mark_unserviceable(request.ride_id)
                        return

                # 2. Score and rank candidates
                ranked = sorted(candidates, key=score_candidate)

                # 3. Try each candidate in order until one accepts
                for candidate in ranked:
                    accepted = await self._offer_to_driver(request, candidate)
                    if accepted:
                        return

            # All candidates declined — loop and re-search
            await asyncio.sleep(1)

        await self._mark_unserviceable(request.ride_id)

    async def _offer_to_driver(
        self, request: RideRequest, candidate: DriverCandidate
    ) -> bool:
        """
        Acquires distributed lock on driver, transitions ride to OFFERED,
        pushes offer to driver via WebSocket manager, and waits for ACK.
        Returns True if driver accepted within 15 seconds.
        """
        async with self._lock_coordinator.lock(
            candidate.driver_id, request.ride_id
        ) as handle:
            if handle is None:
                log.debug("Driver %s locked by another dispatch worker", candidate.driver_id)
                return False

            # Transition ride → OFFERED with fencing token guard
            async with self._pg_pool.acquire() as conn:
                row = await conn.fetchrow(
                    """
                    UPDATE rides
                    SET    status        = 'OFFERED',
                           driver_id    = $1,
                           offered_at   = now(),
                           last_lock_token = $2
                    WHERE  ride_id      = $3
                      AND  status       = 'REQUESTED'
                      AND  last_lock_token < $2
                    RETURNING ride_id
                    """,
                    candidate.driver_id,
                    handle.fencing_token,
                    request.ride_id,
                )
                if row is None:
                    # Fencing token rejected (stale lock) or ride no longer REQUESTED
                    log.warning("Fencing token rejected for ride=%s driver=%s token=%d",
                                request.ride_id, candidate.driver_id, handle.fencing_token)
                    return False

                # Log state transition
                await conn.execute(
                    """
                    INSERT INTO ride_state_transitions
                        (ride_id, from_status, to_status, actor_id, lock_token)
                    VALUES ($1, 'REQUESTED', 'OFFERED', $2, $3)
                    """,
                    request.ride_id, candidate.driver_id, handle.fencing_token,
                )

            # Publish offer event to Kafka (notification service will push to driver)
            offer_payload = {
                "event":      "RIDE_OFFER",
                "ride_id":    request.ride_id,
                "driver_id":  candidate.driver_id,
                "pickup_lat": request.pickup_lat,
                "pickup_lng": request.pickup_lng,
                "expires_at": time.time() + OFFER_TIMEOUT_S,
            }
            headers: list[tuple[str, bytes]] = []
            otel_inject(offer_payload, setter=lambda c, k, v: headers.append((k, v.encode())))

            await self._producer.send(
                "ride_offers",
                key=candidate.driver_id.encode(),
                value=offer_payload,
                headers=headers,
            )

            # Wait for driver ACK via a Redis pub/sub or WebSocket callback
            try:
                accepted = await asyncio.wait_for(
                    self._wait_for_driver_response(request.ride_id, candidate.driver_id),
                    timeout=OFFER_TIMEOUT_S,
                )
            except asyncio.TimeoutError:
                accepted = False

            if accepted:
                await self._confirm_acceptance(
                    request.ride_id, candidate.driver_id, handle.fencing_token
                )
            else:
                await self._revert_offer(
                    request.ride_id, candidate.driver_id, handle.fencing_token
                )

            return accepted

    async def _wait_for_driver_response(self, ride_id: str, driver_id: str) -> bool:
        """
        Blocks until the driver accepts/declines or OFFER_TIMEOUT_S elapses.
        Real implementation subscribes to a Redis pub/sub channel:
            SUBSCRIBE offer_response:{ride_id}:{driver_id}
        """
        raise NotImplementedError("Wire to Redis pub/sub in production")

    async def _confirm_acceptance(
        self, ride_id: str, driver_id: str, fencing_token: int
    ) -> None:
        async with self._pg_pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE rides
                SET    status         = 'ACCEPTED',
                       accepted_at   = now(),
                       last_lock_token = $1
                WHERE  ride_id       = $2
                  AND  status        = 'OFFERED'
                  AND  last_lock_token <= $1
                """,
                fencing_token, ride_id,
            )
            await conn.execute(
                "UPDATE drivers SET is_available = FALSE WHERE driver_id = $1",
                driver_id,
            )
            await conn.execute(
                """
                INSERT INTO ride_state_transitions
                    (ride_id, from_status, to_status, actor_id, lock_token)
                VALUES ($1, 'OFFERED', 'ACCEPTED', $2, $3)
                """,
                ride_id, driver_id, fencing_token,
            )

        await self._producer.send(
            "ride_matches",
            key=ride_id.encode(),
            value={"event": "RIDE_ACCEPTED", "ride_id": ride_id, "driver_id": driver_id},
        )

    async def _revert_offer(
        self, ride_id: str, driver_id: str, fencing_token: int
    ) -> None:
        """Revert OFFERED → REQUESTED so the ride re-enters the dispatch loop."""
        async with self._pg_pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE rides
                SET    status    = 'REQUESTED',
                       driver_id = NULL,
                       offered_at = NULL,
                       last_lock_token = $1
                WHERE  ride_id   = $2
                  AND  status    = 'OFFERED'
                """,
                fencing_token, ride_id,
            )
            # Driver becomes available again
            await conn.execute(
                "UPDATE drivers SET is_available = TRUE WHERE driver_id = $1",
                driver_id,
            )

    async def _mark_unserviceable(self, ride_id: str) -> None:
        log.error("No driver found after max retries — cancelling ride=%s", ride_id)
        async with self._pg_pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE rides SET status = 'CANCELLED', cancelled_at = now()
                WHERE  ride_id = $1 AND status = 'REQUESTED'
                """,
                ride_id,
            )
        await self._producer.send(
            "ride_status_events",
            key=ride_id.encode(),
            value={"event": "RIDE_UNSERVICEABLE", "ride_id": ride_id},
        )
