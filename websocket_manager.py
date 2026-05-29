"""
services/websocket-manager/websocket_manager.py

Stateful WebSocket connection manager for driver telemetry ingestion.

Responsibilities:
  1. Accept and maintain persistent WSS connections from driver clients.
  2. Validate and publish location telemetry to Kafka (driver_positions topic).
  3. Route inbound push messages (ride offers, cancellations) from Kafka back
     to the correct driver WebSocket.
  4. Handle driver connection state in Redis for cross-node routing.
  5. Consume driver_suspension_events and forcefully terminate offending connections.

Scaling model:
  - Multiple WebSocket manager nodes run behind a Layer-4 load balancer.
  - Each node maintains its own in-memory {driver_id → WebSocket} map.
  - Redis stores the mapping {driver_id → node_id} so other services can
    route messages to the correct node via node-to-node HTTP or Redis pub/sub.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from typing import Dict, Optional

import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, status
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from pydantic import BaseModel, Field, validator

log    = logging.getLogger(__name__)
tracer = trace.get_tracer("websocket-manager")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
NODE_ID              = os.getenv("NODE_ID", str(uuid.uuid4())[:8])
KAFKA_BOOTSTRAP      = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_URL            = os.getenv("REDIS_URL", "redis://localhost:6379")
PING_INTERVAL_S      = int(os.getenv("PING_INTERVAL_S", "4"))
STALE_THRESHOLD_S    = int(os.getenv("STALE_THRESHOLD_S", "30"))   # evict if silent > 30s
CONNECTION_TTL_S     = int(os.getenv("CONNECTION_TTL_S", "3600"))   # Redis key TTL

# ---------------------------------------------------------------------------
# Telemetry event schema (validated before publishing to Kafka)
# ---------------------------------------------------------------------------
class TelemetryEvent(BaseModel):
    driver_id:       str   = Field(..., description="UUID of the driver")
    timestamp:       int   = Field(..., ge=0, description="Unix epoch milliseconds")
    latitude:        float = Field(..., ge=-90.0,  le=90.0)
    longitude:       float = Field(..., ge=-180.0, le=180.0)
    speed_kph:       float = Field(0.0, ge=0.0, le=250.0)
    bearing:         float = Field(0.0, ge=0.0, le=360.0)
    accuracy_metres: float = Field(0.0, ge=0.0)

    @validator("timestamp")
    def timestamp_not_stale(cls, v):
        age_s = (time.time() * 1000 - v) / 1000
        if age_s > STALE_THRESHOLD_S:
            raise ValueError(f"Telemetry timestamp is {age_s:.1f}s stale (max {STALE_THRESHOLD_S}s)")
        return v


# ---------------------------------------------------------------------------
# Connection registry (process-local)
# ---------------------------------------------------------------------------
class ConnectionRegistry:
    def __init__(self):
        self._connections: Dict[str, WebSocket] = {}

    def register(self, driver_id: str, ws: WebSocket) -> None:
        self._connections[driver_id] = ws
        log.info("Driver connected: %s (total: %d)", driver_id, len(self._connections))

    def unregister(self, driver_id: str) -> None:
        self._connections.pop(driver_id, None)
        log.info("Driver disconnected: %s (total: %d)", driver_id, len(self._connections))

    def get(self, driver_id: str) -> Optional[WebSocket]:
        return self._connections.get(driver_id)

    @property
    def active_count(self) -> int:
        return len(self._connections)


# ---------------------------------------------------------------------------
# WebSocket Manager Application
# ---------------------------------------------------------------------------
app      = FastAPI(title="WebSocket Connection Manager")
registry = ConnectionRegistry()
FastAPIInstrumentor.instrument_app(app)

_producer: Optional[AIOKafkaProducer] = None
_redis:    Optional[aioredis.Redis]   = None


@app.on_event("startup")
async def startup():
    global _producer, _redis

    _redis = aioredis.from_url(REDIS_URL, decode_responses=True)

    _producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode() if k else None,
        value_serializer=lambda v: json.dumps(v).encode(),
        # Idempotent producer: exactly-once delivery semantics within a session
        enable_idempotence=True,
        acks="all",
    )
    await _producer.start()

    # Background task: consume offer/notification events and push to drivers
    asyncio.create_task(_consume_push_events())
    asyncio.create_task(_consume_suspension_events())

    log.info("WebSocket manager node=%s started", NODE_ID)


@app.on_event("shutdown")
async def shutdown():
    if _producer:
        await _producer.stop()
    if _redis:
        await _redis.close()


# ---------------------------------------------------------------------------
# Driver WebSocket endpoint
# ---------------------------------------------------------------------------
@app.websocket("/ws/driver")
async def driver_websocket(ws: WebSocket, driver_id: str):
    """
    Persistent WebSocket for driver telemetry ingestion and push delivery.

    Protocol (text frames, JSON):
      INBOUND  (driver → server): TelemetryEvent JSON
      OUTBOUND (server → driver): {"type": "RIDE_OFFER", ...} | {"type": "PING"}
    """
    await ws.accept()

    # Validate driver_id format
    try:
        uuid.UUID(driver_id)
    except ValueError:
        await ws.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid driver_id format")
        return

    registry.register(driver_id, ws)

    # Store node affinity in Redis so other services can locate this connection
    await _redis.setex(
        f"ws:driver:{driver_id}:node",
        CONNECTION_TTL_S,
        NODE_ID,
    )

    # Publish driver_online event
    await _producer.send(
        "driver_status_events",
        key=driver_id,
        value={"event": "DRIVER_ONLINE", "driver_id": driver_id, "node_id": NODE_ID},
    )

    try:
        async for raw_message in ws.iter_text():
            await _handle_telemetry(driver_id, raw_message)
    except WebSocketDisconnect:
        log.info("Driver %s disconnected normally", driver_id)
    except Exception as exc:
        log.error("WebSocket error for driver=%s: %s", driver_id, exc)
    finally:
        registry.unregister(driver_id)
        await _redis.delete(f"ws:driver:{driver_id}:node")
        await _producer.send(
            "driver_status_events",
            key=driver_id,
            value={"event": "DRIVER_OFFLINE", "driver_id": driver_id, "node_id": NODE_ID},
        )


async def _handle_telemetry(driver_id: str, raw: str) -> None:
    """Validate and publish one telemetry ping to Kafka."""
    with tracer.start_as_current_span("ws.handle_telemetry") as span:
        span.set_attribute("driver_id", driver_id)
        try:
            event = TelemetryEvent.parse_raw(raw)
        except Exception as exc:
            log.warning("Invalid telemetry from driver=%s: %s", driver_id, exc)
            return

        if event.driver_id != driver_id:
            log.warning("driver_id mismatch in payload vs connection for driver=%s", driver_id)
            return

        # Kafka partition key = driver_id → guarantees ordered delivery per driver
        await _producer.send(
            "driver_positions",
            key=driver_id,
            value=event.dict(),
        )

        # Refresh Redis connection TTL on every ping
        await _redis.setex(
            f"ws:driver:{driver_id}:node",
            CONNECTION_TTL_S,
            NODE_ID,
        )


# ---------------------------------------------------------------------------
# Background: push ride offers to drivers
# ---------------------------------------------------------------------------
async def _consume_push_events() -> None:
    """
    Consumes ride_offers from Kafka and pushes them to the target driver WebSocket.
    If the driver is connected to this node, deliver directly.
    If not, the message is consumed by the node holding that connection.
    """
    consumer = AIOKafkaConsumer(
        "ride_offers",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"ws-manager-push-{NODE_ID}",
        value_deserializer=lambda b: json.loads(b.decode()),
        auto_offset_reset="latest",
    )
    await consumer.start()
    try:
        async for msg in consumer:
            payload   = msg.value
            driver_id = payload.get("driver_id")
            if not driver_id:
                continue
            ws = registry.get(driver_id)
            if ws:
                try:
                    await ws.send_json({"type": "RIDE_OFFER", **payload})
                    log.debug("Pushed ride offer to driver=%s", driver_id)
                except Exception as exc:
                    log.warning("Failed to push offer to driver=%s: %s", driver_id, exc)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Background: consume suspension events and terminate offending connections
# ---------------------------------------------------------------------------
async def _consume_suspension_events() -> None:
    """
    Flink detects low-rated drivers and publishes to driver_suspension_events.
    This consumer forcefully closes the offending WebSocket.
    """
    consumer = AIOKafkaConsumer(
        "driver_suspension_events",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"ws-manager-suspension-{NODE_ID}",
        value_deserializer=lambda b: json.loads(b.decode()),
        auto_offset_reset="latest",
    )
    await consumer.start()
    try:
        async for msg in consumer:
            payload   = msg.value
            driver_id = payload.get("driver_id")
            if not driver_id:
                continue
            ws = registry.get(driver_id)
            if ws:
                log.warning("Suspending driver=%s avg_rating=%.2f",
                            driver_id, payload.get("avg_rating", 0))
                try:
                    await ws.send_json({
                        "type":    "SUSPENDED",
                        "reason":  "Rating below acceptable threshold",
                        "avg_rating": payload.get("avg_rating"),
                    })
                    await ws.close(code=status.WS_1008_POLICY_VIOLATION)
                except Exception:
                    pass
                registry.unregister(driver_id)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Health / metrics endpoints
# ---------------------------------------------------------------------------
@app.get("/health")
async def health():
    return {"status": "ok", "node_id": NODE_ID, "active_connections": registry.active_count}
