"""Kafka producer of the PayFlow simulator (topic "transactions", Avro, Schema Registry).

Examples (PowerShell, repository root):
  .\\.venv\\Scripts\\python -m generator.producer --rate 10 --duration 60 --seed 42
  .\\.venv\\Scripts\\python -m generator.producer --rate 10 --duration 15 --schema v2
  .\\.venv\\Scripts\\python -m generator.producer --rate 10 --count 5 --dry-run

The schema must already be registered (auto.register.schemas=False): the contract is
owned by register_schema, never changed by a producer as a side effect.
Console output is ASCII only (Windows console).
"""

from __future__ import annotations

import argparse
import json
import random
import struct
import sys
import time
from functools import partial
from typing import Any

from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from generator.config import KAFKA_CLIENT_DEFAULTS, Settings, add_connection_args, load_settings, read_schema_text
from generator.scenarios import LabelStats, PoolExhaustedError, TransactionGenerator

STATS_INTERVAL_S = 5.0
FLUSH_TIMEOUT_S = 30.0
MAX_POISON_SCHEMA_ID = 2**31 - 1  # an id that does not exist in the registry


# ---------------------------------------------------------------------------- arguments
def _rate(text: str) -> float:
    value = float(text)
    if value < 1.0:
        raise argparse.ArgumentTypeError("rate must be >= 1 message per second")
    return value


def _fraction(text: str) -> float:
    value = float(text)
    if not 0.0 <= value <= 0.2:
        raise argparse.ArgumentTypeError("must be between 0 and 0.2")
    return value


def _positive(text: str) -> float:
    value = float(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return value


def _count(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m generator.producer", description=__doc__.split("\n\n")[0])
    parser.add_argument("--rate", type=_rate, default=10.0, help="target rate in messages per second (default 10)")
    parser.add_argument("--duration", type=_positive, default=60.0, help="stop after this many seconds (default 60)")
    parser.add_argument("--count", type=_count, help="stop after this many messages (whichever comes first)")
    parser.add_argument("--fraud-rate", type=_fraction, default=0.02, help="share of events labelled fraud (default 0.02)")
    parser.add_argument("--anomaly-rate", type=_fraction, default=0.03, help="share of events labelled anomaly (default 0.03)")
    parser.add_argument("--poison-rate", type=_fraction, default=0.0, help="share of non-Avro messages (default 0)")
    parser.add_argument("--schema", choices=("v1", "v2"), default="v1", help="value schema (v2 fills device_id)")
    parser.add_argument("--seed", type=int, help="random seed (default: random, printed for replay)")
    parser.add_argument("--pool-size", type=int, help="number of customers (default max(5000, rate x 300))")
    parser.add_argument("--dry-run", action="store_true", help="print JSON lines on stdout, no Kafka")
    add_connection_args(parser)
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------- helpers
def percentile(values: list[float], pct: float) -> float:
    """Nearest-rank percentile (0 if empty)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, round(pct / 100.0 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def poison_payload(rng: random.Random, schema_id: int) -> bytes:
    """Bytes that no Avro deserializer can read, three flavours:
    0. plain JSON text: no Confluent header (first byte is not the magic byte 0);
    1. valid header (magic byte + real schema id) but a truncated Avro body;
    2. header pointing to a schema id that does not exist in the registry."""
    kind = rng.randrange(3)
    if kind == 0:
        return b'{"transaction_id": "not-avro", "amount": 12.5}'
    if kind == 1:
        # 0x48 = zig-zag varint for 36: announces a 36-byte string, only 2 bytes follow.
        return b"\x00" + struct.pack(">I", schema_id) + b"\x48ab"
    return b"\x00" + struct.pack(">I", MAX_POISON_SCHEMA_ID) + b"\x00\x00\x00\x00"


class DeliveryTracker:
    """Delivery callback: counts successes and failures, measures the delivery latency
    (time between produce() and the broker acknowledgement, acks=all)."""

    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0
        self.latencies_ms: list[float] = []
        self.errors: dict[str, int] = {}

    def callback(self, sent_at: float, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
            key = str(err)
            self.errors[key] = self.errors.get(key, 0) + 1
        else:
            self.delivered += 1
            self.latencies_ms.append((time.perf_counter() - sent_at) * 1000.0)


def flush_with_timeout(producer: Producer, timeout_s: float) -> int:
    """flush() in 1 s slices (stays responsive); returns the messages still pending."""
    deadline = time.monotonic() + timeout_s
    remaining = len(producer)
    while remaining > 0 and time.monotonic() < deadline:
        remaining = producer.flush(1.0)
    return remaining


def print_error(message: str) -> None:
    print(f"ERROR: {message}", file=sys.stderr)


# ---------------------------------------------------------------------------- dry run
def run_dry(generator: TransactionGenerator, args: argparse.Namespace) -> int:
    """JSON lines on stdout (simulated clock: no waiting), summary on stderr."""
    total = args.count if args.count is not None else int(args.duration * args.rate)
    start_ms = time.time_ns() // 1_000_000
    period_ms = 1000.0 / args.rate
    stats = LabelStats()
    records = [generator.next_event(start_ms + int(i * period_ms)) for i in range(total)]
    in_flight = generator.drain(start_ms + int(total * period_ms))  # complete in-flight scenarios
    for record in records + in_flight:
        stats.add(record)
        sys.stdout.write(json.dumps(record, ensure_ascii=True) + "\n")
    sys.stdout.flush()
    print(f"dry run: {stats.events} events ({len(in_flight)} to complete in-flight scenarios), "
          f"seed {args.seed}, schema {args.schema} (no Kafka, no poison)", file=sys.stderr)
    for line in stats.report_lines(args.fraud_rate, args.anomaly_rate):
        print(line, file=sys.stderr)
    return 0


# ---------------------------------------------------------------------------- Kafka run
def preflight(settings: Settings, args: argparse.Namespace, schema_text: str) -> tuple[SchemaRegistryClient, int] | None:
    """Fails early, with a clear message, if the schema is not registered."""
    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    try:
        registered = registry.lookup_schema(settings.value_subject, Schema(schema_text, "AVRO"))
    except SchemaRegistryError as exc:
        if exc.http_status_code == 404:
            hint = (".\\pf.ps1 register" if args.schema == "v1"
                    else ".\\.venv\\Scripts\\python -m generator.register_schema --schema schemas/transaction_v2.avsc")
            print_error(f"schema {args.schema} is not registered under subject '{settings.value_subject}' "
                        f"({exc.error_message}). The producer never registers schemas itself "
                        f"(auto.register.schemas=False). Register it first: {hint}")
            return None
        print_error(f"Schema Registry error: {exc}")
        return None
    except Exception as exc:  # connection refused, DNS, timeout...
        print_error(f"Schema Registry unreachable at {settings.schema_registry_url} ({exc}). "
                    "Start the platform: .\\pf.ps1 up")
        return None
    return registry, registered.schema_id


def check_topic(producer: Producer, settings: Settings) -> bool:
    """The topic must exist: automatic topic creation is disabled on the broker."""
    try:
        metadata = producer.list_topics(topic=settings.topic, timeout=10)
    except KafkaException as exc:
        print_error(f"Kafka unreachable at {settings.bootstrap_servers} ({exc}). Start the platform: .\\pf.ps1 up")
        return False
    topic = metadata.topics.get(settings.topic)
    if topic is None or topic.error is not None:
        reason = topic.error if topic is not None else "no metadata"
        print_error(f"topic '{settings.topic}' not found ({reason}). Create the topics: .\\pf.ps1 topics")
        return False
    return True


def run_kafka(generator: TransactionGenerator, args: argparse.Namespace, settings: Settings) -> int:
    schema_text = read_schema_text(args.schema)
    checked = preflight(settings, args, schema_text)
    if checked is None:
        return 2
    registry, schema_id = checked

    value_serializer = AvroSerializer(registry, schema_text, conf={"auto.register.schemas": False})
    key_serializer = StringSerializer("utf_8")
    producer = Producer({
        **KAFKA_CLIENT_DEFAULTS,
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "payflow-generator",
        # Durability: the leader waits for all in-sync replicas (1 here, 2+ in production).
        "acks": "all",
        # No duplicates nor reordering caused by internal retries (sequence numbers).
        "enable.idempotence": True,
        # Wait up to 20 ms to group messages into batches: fewer requests, better compression.
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    if not check_topic(producer, settings):
        return 2

    key_ctx = SerializationContext(settings.topic, MessageField.KEY)
    value_ctx = SerializationContext(settings.topic, MessageField.VALUE)
    tracker = DeliveryTracker()
    labels = LabelStats()
    # Separate random stream: the poison rate does not change the sequence of events.
    poison_rng = random.Random(args.seed ^ 0x5EED) if args.poison_rate > 0 else None
    poison_count = 0

    def produce(key: bytes, value: bytes) -> None:
        callback = partial(tracker.callback, time.perf_counter())
        try:
            producer.produce(settings.topic, key=key, value=value, on_delivery=callback)
        except BufferError:  # local queue full: serve deliveries, then retry once
            producer.poll(0.5)
            producer.produce(settings.topic, key=key, value=value, on_delivery=callback)
        producer.poll(0)  # serves the delivery callbacks of earlier messages

    print(f"producer: topic={settings.topic} subject={settings.value_subject} schema={args.schema} "
          f"(id {schema_id}) seed={args.seed} rate={args.rate:g}/s duration={args.duration:g}s"
          f"{f' count={args.count}' if args.count else ''} customers={generator.customers.size}")
    print(f"targets: fraud {100 * args.fraud_rate:.2f} %, anomalies {100 * args.anomaly_rate:.2f} %, "
          f"poison {100 * args.poison_rate:.2f} %   (Ctrl+C to stop)")

    start = time.perf_counter()
    deadline = start + args.duration
    next_stats = start + STATS_INTERVAL_S
    max_catch_up = max(1, int(args.rate * 0.1))  # never more than 100 ms worth at once
    sent = 0
    last_sent, last_time = 0, start
    stop_reason = "duration"
    try:
        while True:
            now = time.perf_counter()
            if now >= next_stats:
                interval_rate = (sent - last_sent) / (now - last_time)
                print(f"[{now - start:6.1f} s] sent={sent} delivered={tracker.delivered} failed={tracker.failed} "
                      f"rate={interval_rate:.1f}/s p95={percentile(tracker.latencies_ms, 95):.1f} ms")
                last_sent, last_time = sent, now
                next_stats += STATS_INTERVAL_S
            if args.count is not None and sent >= args.count:
                stop_reason = "count"
                break
            if now >= deadline:
                break
            # Pacing: message k is due at start + k / rate (token bucket with catch-up).
            due = int((now - start) * args.rate) + 1 - sent
            if due <= 0:
                wait = start + sent / args.rate - now
                producer.poll(min(max(wait, 0.0), 0.05))  # waits AND serves callbacks
                continue
            for _ in range(min(due, max_catch_up)):
                if args.count is not None and sent >= args.count:
                    break
                if poison_rng is not None and poison_rng.random() < args.poison_rate:
                    produce(b"poison", poison_payload(poison_rng, schema_id))
                    poison_count += 1
                else:
                    record = generator.next_event(time.time_ns() // 1_000_000)
                    labels.add(record)
                    produce(key_serializer(record["customer_id"], key_ctx), value_serializer(record, value_ctx))
                sent += 1
    except KeyboardInterrupt:
        stop_reason = "Ctrl+C"
        print("interrupted (Ctrl+C): flushing the messages still in flight...")
    except PoolExhaustedError as exc:
        stop_reason = "error"
        print_error(str(exc))
    # Never stop in the middle of a scenario: the rest of a VELOCITY burst (or the second
    # payment of a GEO_IMPOSSIBLE pair) is sent now. --count may be exceeded by these few.
    in_flight = 0
    if stop_reason != "error":
        for record in generator.drain(time.time_ns() // 1_000_000):
            labels.add(record)
            produce(key_serializer(record["customer_id"], key_ctx), value_serializer(record, value_ctx))
            sent += 1
            in_flight += 1
    sending_time = time.perf_counter() - start
    not_flushed = flush_with_timeout(producer, FLUSH_TIMEOUT_S)

    lat = tracker.latencies_ms
    print("-------------------- producer summary --------------------")
    print(f"stopped by        : {stop_reason} after {sending_time:.1f} s of sending")
    print(f"seed / schema     : {args.seed} / {args.schema} (schema id {schema_id})")
    print(f"sent              : {sent} messages ({labels.events} Avro events, {poison_count} poison; "
          f"{in_flight} sent at stop to complete in-flight scenarios)")
    print(f"delivered         : {tracker.delivered}")
    print(f"failed            : {tracker.failed}")
    print(f"not flushed       : {not_flushed}")
    print(f"effective rate    : {sent / sending_time if sending_time else 0:.1f} msg/s (target {args.rate:g} msg/s)")
    print(f"delivery latency  : p50 {percentile(lat, 50):.1f} ms, p95 {percentile(lat, 95):.1f} ms, "
          f"max {max(lat) if lat else 0:.1f} ms")
    for line in labels.report_lines(args.fraud_rate, args.anomaly_rate):
        print(line)
    for error, count in list(tracker.errors.items())[:5]:
        print(f"delivery error    : {count} x {error}")
    return 0 if tracker.failed == 0 and not_flushed == 0 and stop_reason != "error" else 1


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(1, 2**31)
    settings = load_settings(args)
    try:
        generator = TransactionGenerator(
            seed=args.seed, rate=args.rate, fraud_rate=args.fraud_rate, anomaly_rate=args.anomaly_rate,
            schema_version=args.schema, pool_size=args.pool_size,
        )
    except ValueError as exc:
        print_error(str(exc))
        return 2
    if args.dry_run:
        return run_dry(generator, args)
    return run_kafka(generator, args, settings)


if __name__ == "__main__":
    sys.exit(main())
