# High-Concurrency Ride-Sharing Platform — Capstone Blueprint

A production-grade, educational reference implementation of a distributed ride-sharing backend.
Designed for maximum architectural clarity across every subsystem.

## Architecture Overview

```
Rider Client          Driver Client
     │                     │
 REST/HTTPS           WSS Persistent
     │                     │
     ▼                     ▼
API Gateway ──────► WebSocket Connection Manager
     │                     │
     │                     ▼
     │            Kafka Ingestion Topic
     │               │         │
     ▼               ▼         ▼
Ride Request   In-Memory    ScyllaDB
 Service       QuadTree     Telemetry
     │             │
     ▼             ▼
 Dispatch Engine (ZooKeeper-coordinated)
     │
     ▼
Notification Service ──► Driver WebSocket Push
```

## Repository Layout

```
rideshare/
├── spatial/
│   ├── quadtree/          C++ in-memory spatial index with fine-grained locks
│   └── geospatial/        Equirectangular projection + Euclidean distance utils
├── services/
│   ├── api-gateway/       JWT auth, rate limiting, edge routing (Python/FastAPI)
│   ├── websocket-manager/ Stateful driver connection manager (Python/FastAPI)
│   ├── ride-request-service/ Booking validation and idempotency (Python)
│   ├── dispatch-engine/   Proximity matching + distributed lock coordination (Python)
│   ├── trip-service/      Ride state machine (Python)
│   └── notification-service/ Push dispatch (Python)
├── streaming/
│   ├── kafka-schemas/     Avro schemas + Schema Registry config
│   └── flink-jobs/        Stream processing SQL and Java jobs
├── storage/
│   ├── scylladb/          CQL schema + TWCS compaction config
│   └── postgres/          Relational schema + migrations
├── coordination/
│   └── distributed-locks/ ZooKeeper + Redis Redlock + DB fallback implementations
├── simulation/
│   └── locust/            Load test scripts (WebSocket drivers + HTTP riders)
├── observability/
│   └── otel/              OpenTelemetry instrumentation + Jaeger config
└── infrastructure/
    └── docker/            docker-compose for full local stack
```

## Key Architectural Decisions

| Concern | Choice | Rationale |
|---|---|---|
| Spatial indexing | Custom in-memory QuadTree | Dynamic density adaptation; educational value |
| Distributed locking | ZooKeeper ephemeral nodes | Monotonic fencing tokens; split-brain safe |
| Telemetry ingest | Kafka + ScyllaDB + TWCS | Ordered per-driver; time-window compaction |
| State machine | PostgreSQL CAS transactions | ACID guarantees on ride lifecycle |
| Stream processing | Apache Flink sliding windows | Real-time rating aggregation + anomaly detection |
| Load testing | Locust greenlets | Thousands of concurrent WebSocket connections |
| Observability | OpenTelemetry + Jaeger | End-to-end distributed trace across Kafka boundaries |

## Quick Start

```bash
cd infrastructure/docker
docker-compose up -d
# Services available at:
# API Gateway:    http://localhost:8000
# Jaeger UI:      http://localhost:16686
# Kafka UI:       http://localhost:8080
# ScyllaDB:       localhost:9042
```

## Corrections from Original Blueprint

1. **`subdivide()` locking**: original swapped child pointers without holding the write lock during
   the final `is_leaf = false` transition. Fixed with RAII write-lock scope covering the swap.
2. **Flink window type**: original prose said "sliding window" but SQL used non-overlapping `TUMBLE`.
   Standardized to `HOP` (sliding window) with 10-min slide, 30-min window for rating aggregation.
3. **Airflow DAG syntax**: empty list literals `exported_zips =` are Python syntax errors.
   Fixed to `exported_zips = []`.
4. **Fencing token DB column**: original described fencing tokens conceptually but didn't wire them
   into the `rides` schema. Added `last_lock_token BIGINT` column with CHECK constraint.
5. **ScyllaDB replication**: original used `'us-east-1': 3`. For true multi-AZ resilience the
   config now uses explicit AZ sub-options with `NetworkTopologyStrategy`.
