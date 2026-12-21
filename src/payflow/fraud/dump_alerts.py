"""`.\\pf.ps1 fraud-dump -RunId <run_id>`: extract the alerts of one streaming run (HOST).

    1. end offsets of every partition of fraud-alerts, taken ONCE at start-up (a
       snapshot: alerts written meanwhile are not read, the extraction always ends)
    2. read every partition from its first offset up to that end offset
    3. decode each message: Confluent framing (magic byte 0 + 4-byte big-endian schema
       id), then Avro with the WRITER schema fetched from the Schema Registry by that
       id; only the ids of the subject fraud-alerts-value are accepted, and their
       schema must be the engine's contract (alert.check_alert_schema)
    4. keep the alerts whose run_id is the requested one and write them to
       data/fraud/alerts_<run_id>.jsonl, one JSON object per message, duplicates
       INCLUDED (the evaluation counts them), plus alerts_<run_id>.meta.json

Timestamps stay integer microseconds since the epoch: the time logical types are not
applied when decoding, so event_time, source_kafka_timestamp and detected_at are the
exact longs of the message (the values the engine computed). Each line also carries
the position of the alert message in fraud-alerts (_kafka_partition, _kafka_offset).

A message that cannot be decoded is counted, never written. No PAN can be in an alert
(the contract has no such field); fraud-eval checks it again on the file.
Nothing is written to Kafka (no commit: throw-away consumer group, auto commit off).
An existing extraction is never replaced without --force.
Host only (.venv: confluent-kafka, fastavro). Console output is ASCII only.

Exit codes: 0 extraction complete and clean; 1 extraction written but with decode
errors or a message count different from the snapshot; 2 nothing written (bad run
id, existing file, Kafka or Schema Registry unreachable, topic missing).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from payflow.common import settings
from payflow.common.pii import CONFLUENT_MAGIC_BYTE, parse_confluent_header
from payflow.common.schema_registry import SchemaRegistry, SchemaRegistryError
from payflow.fraud.alert import ALERT_SUBJECT, ALERT_TOPIC, RUN_ID_PATTERN, check_alert_schema
from payflow.fraud.metrics import duplicate_count

# Logical types NOT applied when decoding: the value stays the long (or int) of the
# wire, i.e. exact microseconds for timestamp-micros (no datetime round trip).
TIME_LOGICAL_TYPES = frozenset({
    "timestamp-millis", "timestamp-micros", "local-timestamp-millis", "local-timestamp-micros",
    "time-millis", "time-micros", "date",
})
# Metadata added to each line (not fields of the Avro contract).
KAFKA_FIELDS = ("_kafka_partition", "_kafka_offset")
IDLE_TIMEOUT_S = 30.0
DECODE_ERROR_KINDS = ("framing", "unknown_schema_id", "avro")


class DecodeError(ValueError):
    def __init__(self, kind: str, detail: str) -> None:
        super().__init__(f"{kind}: {detail}")
        self.kind = kind


def alerts_path(run_id: str, directory: Path | None = None) -> Path:
    return (directory or settings.FRAUD_DATA_DIR) / f"alerts_{run_id}.jsonl"


def meta_path(run_id: str, directory: Path | None = None) -> Path:
    return (directory or settings.FRAUD_DATA_DIR) / f"alerts_{run_id}.meta.json"


def without_time_logical_types(node: Any) -> Any:
    """Copy of an Avro schema (parsed JSON) without the time logical types."""
    if isinstance(node, dict):
        return {key: without_time_logical_types(value) for key, value in node.items()
                if not (key == "logicalType" and value in TIME_LOGICAL_TYPES)}
    if isinstance(node, list):
        return [without_time_logical_types(item) for item in node]
    return node


def decode_alert(value: bytes | None, schema_for_id: Callable[[int], Any]) -> tuple[int, dict[str, Any]]:
    """(schema id, record) of one Confluent-framed Avro message.

    schema_for_id(id) returns the parsed fastavro schema, or None for an id that is not
    an alert schema. Raises DecodeError(kind) with kind in DECODE_ERROR_KINDS; the
    message bytes are never part of the error text."""
    import fastavro

    try:
        magic, schema_id, payload = parse_confluent_header(value)
    except ValueError as exc:
        raise DecodeError("framing", str(exc)) from None
    if magic != CONFLUENT_MAGIC_BYTE:
        raise DecodeError("framing", f"magic byte {magic}, expected {CONFLUENT_MAGIC_BYTE}")
    parsed = schema_for_id(schema_id)
    if parsed is None:
        raise DecodeError("unknown_schema_id", f"schema id {schema_id} is not a version of {ALERT_SUBJECT}")
    buffer = io.BytesIO(payload)
    try:
        record = fastavro.schemaless_reader(buffer, parsed, None)
    except Exception as exc:  # truncated body, bad enum index, invalid UTF-8...
        raise DecodeError("avro", type(exc).__name__) from None
    if buffer.tell() != len(payload):
        raise DecodeError("avro", f"{len(payload) - buffer.tell()} trailing byte(s) after the record")
    return schema_id, record


@dataclass
class Extraction:
    """What one extraction found (counts only, no value)."""

    run_id: str
    partitions: dict[int, tuple[int, int]] = field(default_factory=dict)  # partition -> (start, end)
    messages_read: int = 0
    run_lines: list[dict[str, Any]] = field(default_factory=list)
    other_runs: Counter = field(default_factory=Counter)
    decode_errors: Counter = field(default_factory=Counter)
    schema_ids: Counter = field(default_factory=Counter)
    key_mismatch: int = 0

    @property
    def expected_messages(self) -> int:
        return sum(end - start for start, end in self.partitions.values())

    @property
    def duplicates(self) -> int:
        return duplicate_count(line["alert_id"] for line in self.run_lines)

    @property
    def clean(self) -> bool:
        return not self.decode_errors and self.messages_read == self.expected_messages

    def add(self, partition: int, offset: int, key: bytes | None, value: bytes | None,
            schema_for_id: Callable[[int], Any]) -> None:
        """Account for one message of fraud-alerts."""
        self.messages_read += 1
        try:
            schema_id, record = decode_alert(value, schema_for_id)
        except DecodeError as exc:
            self.decode_errors[exc.kind] += 1
            return
        self.schema_ids[schema_id] += 1
        if key is None or key.decode("utf-8", "replace") != record.get("card_token"):
            self.key_mismatch += 1  # the Kafka key of an alert is its card_token
        if record.get("run_id") != self.run_id:
            self.other_runs[str(record.get("run_id"))] += 1
            return
        self.run_lines.append({**record, "_kafka_partition": int(partition), "_kafka_offset": int(offset)})

    def summary_lines(self) -> list[str]:
        ends = " ".join(f"p{p}={start}..{end}" for p, (start, end) in sorted(self.partitions.items()))
        errors = ", ".join(f"{kind} {self.decode_errors[kind]}" for kind in DECODE_ERROR_KINDS)
        others = ", ".join(f"{run} {n}" for run, n in sorted(self.other_runs.items())) or "-"
        return [
            f"snapshot          : topic {ALERT_TOPIC}, offsets {ends} ({self.expected_messages} messages)",
            f"messages read     : {self.messages_read}",
            f"alerts of the run : {len(self.run_lines)} ({self.run_id})",
            f"another run       : {sum(self.other_runs.values())} ({others})",
            f"duplicate alert_id: {self.duplicates}",
            f"decode errors     : {sum(self.decode_errors.values())} ({errors})",
            f"schema ids        : {', '.join(f'{sid}={n}' for sid, n in sorted(self.schema_ids.items())) or '-'}",
            f"key != card_token : {self.key_mismatch}",
        ]

    def meta(self, file_sha256: str, extracted_at: datetime) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "extracted_at": extracted_at.isoformat(),
            "topic": ALERT_TOPIC,
            "snapshot_offsets": {str(p): {"start": s, "end": e} for p, (s, e) in sorted(self.partitions.items())},
            "messages_expected": self.expected_messages,
            "messages_read": self.messages_read,
            "alerts_of_the_run": len(self.run_lines),
            "alerts_of_another_run": dict(self.other_runs),
            "duplicate_alert_ids": self.duplicates,
            "decode_errors": {kind: self.decode_errors[kind] for kind in DECODE_ERROR_KINDS},
            "schema_ids": {str(k): v for k, v in sorted(self.schema_ids.items())},
            "key_not_card_token": self.key_mismatch,
            "timestamps": "integer microseconds since the epoch (Avro long, logical type not applied)",
            "file_sha256": file_sha256,
        }


def to_jsonl(lines: Iterable[dict[str, Any]]) -> str:
    """One JSON object per line, ASCII (floats as their shortest exact repr)."""
    return "".join(json.dumps(line, ensure_ascii=True) + "\n" for line in lines)


def write_new(path: Path, text: str, force: bool) -> None:
    """Write through a temporary file then rename (no half-written file)."""
    if path.exists() and not force:
        raise FileExistsError(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(text, encoding="utf-8", newline="\n")
    os.replace(temporary, path)


def alert_schemas(registry: SchemaRegistry) -> dict[int, Any]:
    """Parsed schema (time logical types removed) of every version of fraud-alerts-value."""
    import fastavro

    parsed = {}
    for version in registry.subject_versions(ALERT_SUBJECT):
        check_alert_schema(version.schema)
        parsed[version.schema_id] = fastavro.parse_schema(without_time_logical_types(json.loads(version.schema)))
    return parsed


def read_snapshot(consumer, extraction: Extraction, schema_for_id: Callable[[int], Any]) -> None:
    """Read every partition from its first offset to the end offset of the snapshot."""
    from confluent_kafka import KafkaError, KafkaException, TopicPartition

    metadata = consumer.list_topics(ALERT_TOPIC, timeout=10)
    topic = metadata.topics.get(ALERT_TOPIC)
    if topic is None or topic.error is not None:
        raise RuntimeError(f"topic {ALERT_TOPIC} not found (run .\\pf.ps1 topics)")
    for partition in sorted(topic.partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(ALERT_TOPIC, partition), timeout=10, cached=False)
        extraction.partitions[partition] = (int(low), int(high))
    remaining = {p for p, (low, high) in extraction.partitions.items() if high > low}
    consumer.assign([TopicPartition(ALERT_TOPIC, p, extraction.partitions[p][0]) for p in sorted(remaining)])
    last_progress = time.monotonic()
    while remaining:
        messages = consumer.consume(num_messages=500, timeout=1.0)
        if not messages:
            if time.monotonic() - last_progress > IDLE_TIMEOUT_S:
                raise RuntimeError(f"no message for {IDLE_TIMEOUT_S:.0f} s before the end of the snapshot "
                                   f"(partitions not finished: {sorted(remaining)})")
            continue
        last_progress = time.monotonic()
        for message in messages:
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            partition, offset = message.partition(), message.offset()
            end = extraction.partitions[partition][1]
            if partition not in remaining or offset >= end:
                continue  # written after the snapshot: not part of this extraction
            extraction.add(partition, offset, message.key(), message.value(), schema_for_id)
            if offset + 1 >= end:
                remaining.discard(partition)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m payflow.fraud.dump_alerts", description=__doc__.split("\n\n")[0])
    parser.add_argument("--run-id", required=True, help="run_id of the streaming run (replay-... or live-...)")
    parser.add_argument("--output-dir", type=Path, default=None, help=f"default {settings.FRAUD_DATA_DIR}")
    parser.add_argument("--force", action="store_true", help="replace an existing extraction of this run")
    return parser.parse_args(argv)


def out(text: str) -> None:
    """ASCII only (Windows console): any other character becomes '?'."""
    sys.stdout.write(text.encode("ascii", "replace").decode("ascii") + "\n")
    sys.stdout.flush()


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Consumer

    from generator.config import KAFKA_CLIENT_DEFAULTS, load_settings  # host connection settings (.env)

    args = parse_args(argv)
    if not RUN_ID_PATTERN.match(args.run_id):
        out(f"[ERROR] invalid run id {args.run_id!r} (expected replay-YYYYMMDDTHHMMSSZ or live-...)")
        return 2
    target = alerts_path(args.run_id, args.output_dir)
    meta_target = meta_path(args.run_id, args.output_dir)
    for path in (target, meta_target):
        if path.exists() and not args.force:
            out(f"[ERROR] {path} already exists: nothing replaced (use --force to extract again)")
            return 2

    connection = load_settings()
    out(f"fraud-dump: run {args.run_id} | Kafka {connection.bootstrap_servers} | "
        f"Schema Registry {connection.schema_registry_url} | subject {ALERT_SUBJECT}")
    try:
        schemas = alert_schemas(SchemaRegistry(connection.schema_registry_url))
    except (SchemaRegistryError, ValueError) as exc:
        out(f"[ERROR] {exc}")
        return 2
    out(f"alert schema ids  : {sorted(schemas)} (versions of {ALERT_SUBJECT}, contract checked)")

    extraction = Extraction(run_id=args.run_id)
    consumer = Consumer({
        **KAFKA_CLIENT_DEFAULTS,
        "bootstrap.servers": connection.bootstrap_servers,
        "group.id": f"payflow-fraud-dump-{datetime.now(timezone.utc):%Y%m%d%H%M%S}",
        "enable.auto.commit": False,      # nothing is written to Kafka, not even an offset
        "auto.offset.reset": "earliest",
    })
    started = time.monotonic()
    try:
        read_snapshot(consumer, extraction, schemas.get)
    except Exception as exc:  # broker unreachable, topic missing, stalled read
        out(f"[ERROR] extraction stopped: {exc}")
        return 2
    finally:
        consumer.close()

    text = to_jsonl(extraction.run_lines)
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    extracted_at = datetime.now(timezone.utc)
    write_new(target, text, args.force)
    write_new(meta_target, json.dumps(extraction.meta(digest, extracted_at), indent=2, sort_keys=True) + "\n",
              args.force)
    out("-------------------- fraud dump summary --------------------")
    for line in extraction.summary_lines():
        out(line)
    out(f"file              : {target} ({len(extraction.run_lines)} lines, sha256 {digest})")
    out(f"metadata          : {meta_target}")
    out(f"duration          : {time.monotonic() - started:.1f} s")
    if extraction.clean:
        out("RESULT: OK - every message of the snapshot read and decoded")
        return 0
    out("RESULT: INCOMPLETE - decode errors or messages missing from the snapshot (file written for inspection)")
    return 1


if __name__ == "__main__":
    sys.exit(main())
