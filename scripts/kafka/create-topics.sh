#!/usr/bin/env bash
# =============================================================================
# PayFlow - explicit creation of the Kafka topics (step 2).
#
# Run by the one-shot "kafka-init" service (docker compose), inside the Docker
# network, so it talks to the broker through the INTERNAL listener kafka:29092.
#   .\pf.ps1 up       -> runs it once after Kafka is healthy
#   .\pf.ps1 topics   -> re-runs it on demand (docker compose run --rm kafka-init)
#
# Idempotent: "--if-not-exists" makes a second run a no-op for topics that
# already exist. Note: it does NOT change the partitions or the configuration
# of an existing topic (use kafka-topics --alter / kafka-configs for that).
#
# Automatic topic creation is disabled on the broker
# (KAFKA_AUTO_CREATE_TOPICS_ENABLE=false): a typo in a topic name fails loudly
# instead of silently creating a "ghost" topic. Topics therefore exist only if
# this script created them.
# =============================================================================

# -e: stop at the first failing command; -u: an unset variable is an error;
# -o pipefail: a pipeline fails if any command in it fails.
set -euo pipefail

BOOTSTRAP="kafka:29092"

# --- Why 3 partitions on a single broker? -------------------------------------
# A partition is the unit of parallelism: a consumer group can have at most one
# active consumer per partition. 3 partitions let Spark (step 3) or 3 console
# consumers read in parallel even on one broker, and keep the same topic
# layout as a production cluster. Partitions can be added later but never
# removed, and adding some changes the key -> partition mapping (per-customer
# ordering would break for in-flight data): better to choose the count now.
# The DLQ only receives rare unreadable messages: 1 partition is enough.
TX_PARTITIONS=3
ALERT_PARTITIONS=3
DLQ_PARTITIONS=1

# --- Why replication factor 1 here and 3 in production? -----------------------
# The replication factor is the number of copies of each partition, each on a
# different broker. It cannot exceed the number of brokers: with our single
# broker, 1 is the only possible value (no fault tolerance, acceptable for a
# local platform). In production: RF=3 with min.insync.replicas=2 and
# acks=all, so that a write survives the loss of one broker.
REPLICATION_FACTOR=1

# --- Retention -------------------------------------------------------------------
# retention.ms: how long Kafka keeps messages before deleting old segments.
#   7 days  = 604800000 ms  : lets a consumer that was down for a few days
#                             (or a replay for debugging) re-read the stream.
#   14 days = 1209600000 ms : the DLQ is kept longer, time to investigate and
#                             replay the rejected messages.
# cleanup.policy=delete: old segments are deleted by age (the alternative,
# "compact", keeps only the last value per key, which suits state tables,
# not an event stream where every transaction matters).
SEVEN_DAYS_MS=604800000
FOURTEEN_DAYS_MS=1209600000

# create_topic <name> <partitions> <config...>
create_topic() {
  local name="$1" partitions="$2"
  shift 2
  local config_args=()
  for kv in "$@"; do
    config_args+=(--config "$kv")
  done
  echo "kafka-init: ensuring topic '${name}' (partitions=${partitions}, rf=${REPLICATION_FACTOR})"
  kafka-topics --bootstrap-server "${BOOTSTRAP}" --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    "${config_args[@]}"
}

# Raw card transactions produced by the generator (key = customer_id).
create_topic transactions "${TX_PARTITIONS}" \
  "retention.ms=${SEVEN_DAYS_MS}" "cleanup.policy=delete"

# Alerts produced by the fraud engine (step 5).
create_topic fraud-alerts "${ALERT_PARTITIONS}" \
  "retention.ms=${SEVEN_DAYS_MS}"

# Dead letter queue: messages that cannot be deserialized (steps 3-4).
create_topic transactions-dlq "${DLQ_PARTITIONS}" \
  "retention.ms=${FOURTEEN_DAYS_MS}"

echo "kafka-init: current state of the topics"
# --topic accepts a regular expression (full-name match) for --describe.
kafka-topics --bootstrap-server "${BOOTSTRAP}" --describe \
  --topic 'transactions|fraud-alerts|transactions-dlq'
echo "kafka-init: topics ready."
