#!/usr/bin/env bash
# kafka_setup.sh
# Creates all platform Kafka topics and registers schemas with Confluent Schema Registry.
# Run once against a fresh Kafka cluster before starting any services.
#
# Prerequisites:
#   - kafka-topics.sh on PATH (Confluent Platform or Apache Kafka bin/)
#   - curl for Schema Registry REST API
#   - KAFKA_BOOTSTRAP and SCHEMA_REGISTRY_URL environment variables set

set -euo pipefail

KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"

# ---------------------------------------------------------------------------
# Colour helpers
# ---------------------------------------------------------------------------
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
info()  { echo -e "${GREEN}[INFO]${NC} $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC} $*"; }

# ---------------------------------------------------------------------------
# Topic definitions
# Each entry: "name:partitions:replication-factor:retention-ms"
# partition count is sized for:
#   - driver_positions: 40k drivers × 1 event/4s = 10k events/s
#     → 40 partitions (250 events/s per partition — comfortable headroom)
#   - ride_requests:    peak 4.5k riders × 1 req/30s ≈ 150 req/s → 8 partitions
# ---------------------------------------------------------------------------
declare -a TOPICS=(
    "driver_positions:40:3:86400000"      # 24h retention; consumed by QuadTree + ScyllaDB
    "ride_requests:8:3:3600000"           # 1h retention; consumed by Dispatch Engine
    "ride_offers:8:3:900000"              # 15m retention; time-sensitive offer window
    "ride_matches:8:3:604800000"          # 7d retention; audit trail
    "driver_status_events:16:3:86400000"  # 24h; driver availability transitions
    "ride_status_events:8:3:604800000"    # 7d; full ride lifecycle events
    "payment_events:8:3:2592000000"       # 30d; financial audit
    "rating_events:8:3:86400000"          # 24h; consumed by Flink rating aggregator
    "driver_suspension_events:4:3:3600000" # 1h; WebSocket manager consumes
)

info "Creating Kafka topics on $KAFKA_BOOTSTRAP..."
for entry in "${TOPICS[@]}"; do
    IFS=':' read -r name partitions replication retention <<< "$entry"
    kafka-topics.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --create \
        --if-not-exists \
        --topic "$name" \
        --partitions "$partitions" \
        --replication-factor "$replication" \
        --config retention.ms="$retention" \
        --config cleanup.policy=delete \
        --config min.insync.replicas=2
    info "  Created topic: $name ($partitions partitions, RF=$replication)"
done

# ---------------------------------------------------------------------------
# Register schemas with Schema Registry using BACKWARD_TRANSITIVE compatibility.
# This policy ensures new schema versions can read all previous messages —
# producers can add optional fields; they cannot remove required fields.
# ---------------------------------------------------------------------------
info "Registering schemas with Schema Registry at $SCHEMA_REGISTRY_URL..."

register_schema() {
    local subject="$1"
    local schema_file="$2"
    local schema_type="${3:-JSON}"  # JSON or AVRO

    # First, set compatibility to BACKWARD_TRANSITIVE
    curl -sf -X PUT \
        -H "Content-Type: application/vnd.schemaregistry.v1+json" \
        -d "{\"compatibility\": \"BACKWARD_TRANSITIVE\"}" \
        "$SCHEMA_REGISTRY_URL/config/$subject" > /dev/null

    # Register the schema
    local schema_str
    schema_str=$(cat "$schema_file" | python3 -c "import json,sys; print(json.dumps(json.load(sys.stdin)))")

    local response
    response=$(curl -sf -X POST \
        -H "Content-Type: application/vnd.schemaregistry.v1+json" \
        -d "{\"schemaType\": \"$schema_type\", \"schema\": $schema_str}" \
        "$SCHEMA_REGISTRY_URL/subjects/$subject/versions")

    local id
    id=$(echo "$response" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")
    info "  Registered schema '$subject' → ID $id"
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
register_schema "driver_positions-value" \
    "$SCRIPT_DIR/driver_positions_value.json" "JSON"

info "Kafka setup complete."

# ---------------------------------------------------------------------------
# Verify
# ---------------------------------------------------------------------------
info "Topic list:"
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --list | grep -E \
    "driver_positions|ride_requests|ride_offers|ride_matches|driver_status|ride_status|payment|rating|suspension"
