"""Fraud alert: identifier and record of the Avro contract schemas/fraud_alert_v1.avsc.

No PAN field exists in an alert, by construction: the card is identified by its
salted token (card_token = pan_token of Bronze/Silver) and by customer_id.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, Mapping

# Topic of the alerts and subject of their contract (TopicNameStrategy).
ALERT_TOPIC = "fraud-alerts"
ALERT_SUBJECT = f"{ALERT_TOPIC}-value"
# run_id of the streaming job (field run_id of every alert): mode + UTC start time.
# Shared by the Spark job, the extraction (fraud-dump) and the evaluation (fraud-eval).
RUN_ID_PATTERN = re.compile(r"^(replay|live)-[0-9]{8}T[0-9]{6}Z$")

VELOCITY = "VELOCITY"
AMOUNT_OUTLIER = "AMOUNT_OUTLIER"
GEO_IMPOSSIBLE = "GEO_IMPOSSIBLE"
# Order of the rules inside one transaction, and symbols of the Avro enum FraudRule.
RULES = (VELOCITY, AMOUNT_OUTLIER, GEO_IMPOSSIBLE)

# Field order of schemas/fraud_alert_v1.avsc (tests/test_schemas.py checks it).
ALERT_FIELDS = (
    "alert_id", "run_id", "transaction_id", "card_token", "customer_id", "rule",
    "metric_value", "threshold", "event_time", "source_kafka_timestamp",
    "source_partition", "source_offset", "detected_at", "engine_version",
)


def check_alert_schema(schema_text: str) -> None:
    """The registered alert schema must be the contract the engine writes: field names in
    order (ALERT_FIELDS), the rules as enum symbols, no optional field."""
    schema = json.loads(schema_text)
    names = tuple(f["name"] for f in schema.get("fields", []))
    if names != ALERT_FIELDS:
        raise ValueError(f"subject {ALERT_SUBJECT}: fields {names} differ from the engine's {ALERT_FIELDS}")
    rule = next(f["type"] for f in schema["fields"] if f["name"] == "rule")
    if not isinstance(rule, dict) or tuple(rule.get("symbols", ())) != RULES:
        raise ValueError(f"subject {ALERT_SUBJECT}: rule must be the enum {RULES}")
    optional = [f["name"] for f in schema["fields"] if isinstance(f["type"], list)]
    if optional:
        raise ValueError(f"subject {ALERT_SUBJECT}: optional fields {optional} (the engine writes none)")


def alert_id(transaction_id: str, rule: str) -> str:
    """sha256("<transaction_id>|<rule>") in hex: the same transaction alerted by the
    same rule always gets the same id, whatever the run, the micro-batch split or a
    replay. The Kafka sink is at-least-once: duplicates are counted by this id."""
    return hashlib.sha256(f"{transaction_id}|{rule}".encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Alert:
    """What a rule decided for one transaction (run-independent: no run_id, no
    detection time, so that the streaming run and the offline replay can be
    compared field by field)."""

    alert_id: str
    transaction_id: str
    card_token: str
    customer_id: str
    rule: str
    metric_value: float  # VELOCITY: count in the window; AMOUNT_OUTLIER: z; GEO: km/h
    threshold: float
    event_time_us: int  # microseconds since the epoch (UTC)
    source_kafka_timestamp_us: int
    source_partition: int
    source_offset: int


def make_alert(tx: Mapping[str, Any], rule: str, metric_value: float, threshold: float) -> Alert:
    return Alert(
        alert_id=alert_id(tx["transaction_id"], rule),
        transaction_id=tx["transaction_id"],
        card_token=tx["card_token"],
        customer_id=tx["customer_id"],
        rule=rule,
        metric_value=float(metric_value),
        threshold=float(threshold),
        event_time_us=int(tx["event_time_us"]),
        source_kafka_timestamp_us=int(tx["kafka_timestamp_us"]),
        source_partition=int(tx["kafka_partition"]),
        source_offset=int(tx["kafka_offset"]),
    )


def to_record(alert: Alert, run_id: str, detected_at_us: int, engine_version: str) -> dict[str, Any]:
    """Avro record (field names and order of the contract). Timestamps stay integer
    microseconds: Avro long with logicalType timestamp-micros."""
    return {
        "alert_id": alert.alert_id,
        "run_id": run_id,
        "transaction_id": alert.transaction_id,
        "card_token": alert.card_token,
        "customer_id": alert.customer_id,
        "rule": alert.rule,
        "metric_value": alert.metric_value,
        "threshold": alert.threshold,
        "event_time": alert.event_time_us,
        "source_kafka_timestamp": alert.source_kafka_timestamp_us,
        "source_partition": alert.source_partition,
        "source_offset": alert.source_offset,
        "detected_at": int(detected_at_us),
        "engine_version": engine_version,
    }
