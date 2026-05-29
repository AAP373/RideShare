"""
observability/otel/instrumentation.py

OpenTelemetry setup for all Python microservices.

Provides:
  - Trace context propagation across HTTP (W3C traceparent) and Kafka headers.
  - Structured logging correlated with trace IDs.
  - Metric counters and histograms for key business events.

Usage (in each service's main.py):
    from observability.otel.instrumentation import setup_telemetry
    setup_telemetry(service_name="dispatch-engine")
"""

from __future__ import annotations

import logging
import os
from typing import Optional

from opentelemetry import metrics, trace
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.kafka import KafkaInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.propagate import set_global_textmap
from opentelemetry.propagators.b3 import B3MultiFormat
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

OTLP_ENDPOINT = os.getenv("OTLP_ENDPOINT", "http://localhost:4317")

log = logging.getLogger(__name__)


def setup_telemetry(service_name: str, service_version: str = "1.0.0") -> None:
    """
    Configure OpenTelemetry SDK for a microservice.
    Call once at process startup before creating any spans or meters.
    """
    resource = Resource.create({
        "service.name":    service_name,
        "service.version": service_version,
        "deployment.environment": os.getenv("ENVIRONMENT", "development"),
    })

    _setup_tracing(resource)
    _setup_metrics(resource)
    _setup_propagators()
    _instrument_libraries()

    log.info("OpenTelemetry configured for service=%s endpoint=%s",
             service_name, OTLP_ENDPOINT)


def _setup_tracing(resource: Resource) -> None:
    exporter = OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)


def _setup_metrics(resource: Resource) -> None:
    exporter = OTLPMetricExporter(endpoint=OTLP_ENDPOINT, insecure=True)
    reader   = PeriodicExportingMetricReader(exporter, export_interval_millis=10_000)
    provider = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(provider)


def _setup_propagators() -> None:
    """
    Configure W3C TraceContext + B3 propagation formats.
    W3C is used for HTTP and Kafka headers.
    B3 is included for compatibility with legacy Zipkin instrumentation.
    """
    set_global_textmap(CompositePropagator([
        TraceContextTextMapPropagator(),
        B3MultiFormat(),
    ]))


def _instrument_libraries() -> None:
    """Auto-instrument common libraries to generate spans without manual decoration."""
    AsyncPGInstrumentor().instrument()   # PostgreSQL queries
    RedisInstrumentor().instrument()      # Redis commands
    KafkaInstrumentor().instrument()      # Kafka produce/consume
    # FastAPIInstrumentor is applied per-app instance via:
    #   FastAPIInstrumentor.instrument_app(app)


# ---------------------------------------------------------------------------
# Business metric instruments
# Used across services to track key business events.
# ---------------------------------------------------------------------------
class RideshareMetrics:
    """
    Centralised metric instruments.

    Usage:
        m = RideshareMetrics()
        m.ride_requests_total.add(1, {"vehicle_type": "premium"})
        m.dispatch_latency_ms.record(42.0, {"outcome": "accepted"})
    """

    def __init__(self):
        meter = metrics.get_meter("rideshare.platform")

        self.ride_requests_total = meter.create_counter(
            name="rideshare.ride_requests_total",
            description="Total ride booking requests received",
            unit="1",
        )
        self.dispatch_latency_ms = meter.create_histogram(
            name="rideshare.dispatch_latency_ms",
            description="Time from ride request to first driver offer",
            unit="ms",
        )
        self.driver_offers_total = meter.create_counter(
            name="rideshare.driver_offers_total",
            description="Total offers sent to drivers",
            unit="1",
        )
        self.offer_acceptance_rate = meter.create_histogram(
            name="rideshare.offer_acceptance_rate",
            description="Fraction of offers accepted (0.0 – 1.0)",
            unit="1",
        )
        self.lock_backend_usage = meter.create_counter(
            name="rideshare.lock_backend_usage_total",
            description="Distributed lock acquisitions by backend tier",
            unit="1",
        )
        self.quadtree_query_duration_ms = meter.create_histogram(
            name="rideshare.quadtree_query_duration_ms",
            description="Duration of in-memory QuadTree range queries",
            unit="ms",
        )
        self.active_driver_connections = meter.create_up_down_counter(
            name="rideshare.active_driver_connections",
            description="Current count of active driver WebSocket connections",
            unit="1",
        )
        self.telemetry_ingestion_rate = meter.create_counter(
            name="rideshare.telemetry_pings_total",
            description="Total driver telemetry pings ingested",
            unit="1",
        )
        self.double_assignment_attempts = meter.create_counter(
            name="rideshare.double_assignment_attempts_total",
            description="Cases where fencing token rejected a stale lock holder",
            unit="1",
        )


# ---------------------------------------------------------------------------
# Kafka trace context helpers
# Propagate W3C traceparent through Kafka record headers.
# ---------------------------------------------------------------------------
from opentelemetry.propagate import extract, inject

class KafkaHeaderCarrier(dict):
    """Carrier adapter for Kafka headers (list of (key, bytes) tuples)."""

    def __init__(self, headers: list[tuple[str, bytes]]):
        super().__init__({k: v.decode("utf-8", errors="replace") for k, v in headers})
        self._headers = headers

    def keys(self):
        return super().keys()

    def __getitem__(self, key):
        return super().__getitem__(key)


def inject_kafka_context(headers: list[tuple[str, bytes]]) -> None:
    """Inject current span context into Kafka record headers (call before send)."""
    carrier: dict[str, str] = {}
    inject(carrier)
    for k, v in carrier.items():
        headers.append((k, v.encode()))


def extract_kafka_context(headers: list[tuple[str, bytes]]):
    """Extract span context from Kafka record headers (call in consumer)."""
    carrier = KafkaHeaderCarrier(headers)
    return extract(carrier)
