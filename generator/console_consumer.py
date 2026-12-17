"""Console consumer of the "transactions" topic (Avro, Schema Registry).

Examples (PowerShell, repository root):
  .\\.venv\\Scripts\\python -m generator.console_consumer --from-beginning --max 20
  .\\.venv\\Scripts\\python -m generator.console_consumer --from-beginning --reader-schema v2 --idle-timeout 10

--reader-schema v2: the v2 schema is used as READER schema. Messages written with v1 are
resolved against it and come out with device_id = None: this is what BACKWARD
compatibility guarantees (new readers can read old data).

One line per message: partition/offset, schema id (read from the Confluent header:
magic byte 0 + 4-byte big-endian id), event time, customer, amount + currency, country,
status, device_id (when the reader schema has it), then the injected label if any.
An unreadable message never stops the consumer: it prints [POISON] and goes on.
Console output is ASCII only (Windows console).
"""

from __future__ import annotations

import argparse
import struct
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from generator.config import KAFKA_CLIENT_DEFAULTS, add_connection_args, load_settings, read_schema_text
from generator.scenarios import LabelStats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m generator.console_consumer", description=__doc__.split("\n\n")[0])
    parser.add_argument("--from-beginning", action="store_true",
                        help="read the topic from the start (new unique consumer group)")
    parser.add_argument("--max", type=int, help="stop after N messages")
    parser.add_argument("--idle-timeout", type=float, help="stop after N seconds without a new message")
    parser.add_argument("--reader-schema", choices=("v1", "v2"),
                        help="reader schema (default: each message is read with its writer schema)")
    parser.add_argument("--group", default="payflow-console", help="consumer group id (default payflow-console)")
    add_connection_args(parser)
    return parser.parse_args(argv)


def out(text: str) -> None:
    """Prints ASCII only: any other character becomes '?' (Windows console safety)."""
    sys.stdout.write(text.encode("ascii", "replace").decode("ascii") + "\n")


def schema_id_of(value: bytes | None) -> int | None:
    """Schema id from the Confluent wire format: magic byte 0, then 4-byte big-endian id."""
    if value is None or len(value) < 5 or value[0] != 0:
        return None
    return struct.unpack(">I", value[1:5])[0]


def format_time(value: Any) -> str:
    if isinstance(value, datetime):
        moment = value.astimezone(timezone.utc)
    else:  # raw milliseconds
        moment = datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def format_line(partition: int, offset: int, schema_id: int | None, record: dict[str, Any]) -> str:
    parts = [
        f"p{partition}/o{offset}",
        f"sid={schema_id}",
        format_time(record["event_time"]),
        str(record["customer_id"]),
        f"{record['amount']} {record['currency']}",
        str(record["country"]),
        str(record["status"]),
    ]
    if "device_id" in record:  # present when the reader (or writer) schema is v2
        parts.append(f"device_id={record['device_id']}")
    if record.get("fraud_type_injected"):
        parts.append(f"[FRAUD:{record['fraud_type_injected']}]")
    if record.get("anomaly_type_injected"):
        parts.append(f"[ANOMALY:{record['anomaly_type_injected']}]")
    return " ".join(parts)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = load_settings(args)

    group = args.group
    if args.from_beginning:
        # A brand-new group has no committed offsets: auto.offset.reset=earliest then
        # applies and the whole topic is read again, whatever was read before.
        group = f"{args.group}-{datetime.now(timezone.utc):%Y%m%d%H%M%S}"
    consumer = Consumer({
        **KAFKA_CLIENT_DEFAULTS,
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": group,
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
        # A throw-away group (--from-beginning) does not need to save its position.
        "enable.auto.commit": not args.from_beginning,
    })

    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    reader_text = read_schema_text(args.reader_schema) if args.reader_schema else None
    deserializer = AvroDeserializer(registry, schema_str=reader_text)
    value_ctx = SerializationContext(settings.topic, MessageField.VALUE)

    stats = LabelStats()
    per_schema: Counter[str] = Counter()
    poison = 0
    total = 0
    last_activity = time.monotonic()

    def on_assign(_consumer: Consumer, partitions: list) -> None:
        nonlocal last_activity
        last_activity = time.monotonic()  # the idle timer starts once partitions are assigned
        out(f"assigned partitions: {', '.join(str(p.partition) for p in partitions)}")

    out(f"consumer: topic={settings.topic} group={group} from_beginning={args.from_beginning} "
        f"reader_schema={args.reader_schema or 'writer schema'} (Ctrl+C to stop)")
    consumer.subscribe([settings.topic], on_assign=on_assign)
    stop_reason = "Ctrl+C"
    try:
        while True:
            if args.max is not None and total >= args.max:
                stop_reason = f"--max {args.max}"
                break
            msg = consumer.poll(1.0)
            if msg is None:
                if args.idle_timeout is not None and time.monotonic() - last_activity >= args.idle_timeout:
                    stop_reason = f"no new message for {args.idle_timeout:g} s"
                    break
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    out(f"kafka error: {msg.error()}")
                continue
            last_activity = time.monotonic()
            total += 1
            value = msg.value()
            schema_id = schema_id_of(value)
            try:
                record = deserializer(value, value_ctx)
            except Exception as exc:  # not Avro, unknown schema id, truncated body...
                poison += 1
                out(f"[POISON] p{msg.partition()}/o{msg.offset()} {type(exc).__name__}: {str(exc)[:100]}")
                continue
            per_schema[str(schema_id)] += 1
            stats.add(record)
            out(format_line(msg.partition(), msg.offset(), schema_id, record))
    except KeyboardInterrupt:
        pass
    except KafkaException as exc:
        stop_reason = f"error: {exc}"
    finally:
        consumer.close()

    out("-------------------- consumer summary --------------------")
    out(f"stopped by        : {stop_reason}")
    out(f"messages read     : {total}")
    out(f"by schema id      : {', '.join(f'{sid}={n}' for sid, n in sorted(per_schema.items())) or '-'}")
    out(f"poison messages   : {poison}")
    for line in stats.report_lines():
        out(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
