"""Streaming fraud engine (jobs/fraud_stream.build_engine) in Spark: file source,
trigger availableNow, memory sink.

The Kafka source is replaced by Parquet files holding the columns of a Kafka source row
(key, value, topic, partition, offset, timestamp, timestampType): build_engine() gets
exactly what Kafka would give it. Values are framed like the producer's messages
(Confluent header + Avro of schemas/transaction_v1.avsc or _v2.avsc, encoded by Spark's
to_avro). Expected alerts: rules.process_card called directly on the Silver-valid
transactions. Made-up card numbers (test BIN 400000) and a test salt only.

Scenario (30 messages, 10 files of 3 messages, arrival order):
  card A  6 ECOM payments 1 min apart (3 in v1, 3 in v2)     -> VELOCITY on the 5th and 6th
  card B  POS Casablanca, POS Paris 1 h later, ATM Paris     -> GEO_IMPOSSIBLE on the 2nd
  card C  10 POS payments (mean 100, std 10), 500.00, 130.00 -> AMOUNT_OUTLIER on 500.00 only (z = 3 is not > 3)
  card D  4 ECOM payments in 3 min, 1 rejected (0.00), 1 re-send of the 4th, 22 min later:
          no alert; either of the last two reaching the rules would make 5 in 10 min
  3 poison messages (plain JSON, unknown schema id, truncated body)
"""

from __future__ import annotations

import json
import os
import re
import struct
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.avro.functions import to_avro

from payflow.common.avro_decode import decode_kafka_values
from payflow.common.pii import pan_token
from payflow.common.settings import load_silver_rules
from payflow.fraud.alert import ALERT_FIELDS, AMOUNT_OUTLIER, GEO_IMPOSSIBLE, VELOCITY
from payflow.fraud.config import load_fraud_rules
from payflow.fraud.rules import process_card
from payflow.jobs.fraud_stream import ENGINE_COLUMNS, RunTotals, alert_struct, build_engine

SCHEMAS = Path(__file__).resolve().parents[2] / "schemas"  # mounted read-only in the container
V1 = (SCHEMAS / "transaction_v1.avsc").read_text(encoding="utf-8")
V2 = (SCHEMAS / "transaction_v2.avsc").read_text(encoding="utf-8")
ALERT = (SCHEMAS / "fraud_alert_v1.avsc").read_text(encoding="utf-8")
ALERT_ID = 3  # id of fraud-alerts-value v1 in the platform registry
SALT = "test-salt-of-the-fraud-stream-spark-tests"
RUN_ID = "replay-20261220T000000Z"
UNKNOWN_ID = 2**31 - 1
T0 = datetime(2026, 12, 20, 8, 0, 0, tzinfo=timezone.utc)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
FILE_SIZE = 3
TIMES = ("event_time", "source_kafka_timestamp", "detected_at")

# card -> (customer_id, PAN, Kafka partition): a card always lands on one partition.
CARDS = {
    "A": ("C000001", "4000000000000002", 0),
    "B": ("C000002", "4000000000000010", 1),
    "C": ("C000003", "4000000000000028", 2),
    "D": ("C000004", "4000000000000036", 0),
}
CITY = {"Casablanca": ("MA", "MAD"), "Paris": ("FR", "EUR")}
TX_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()), T.StructField("event_time", T.TimestampType()),
    T.StructField("card_pan", T.StringType()), T.StructField("customer_id", T.StringType()),
    T.StructField("merchant_id", T.StringType()), T.StructField("mcc", T.StringType()),
    T.StructField("channel", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()), T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()), T.StructField("amount", T.StringType()),
    T.StructField("currency", T.StringType()), T.StructField("status", T.StringType()),
    T.StructField("is_fraud_injected", T.BooleanType()), T.StructField("fraud_type_injected", T.StringType()),
    T.StructField("anomaly_type_injected", T.StringType()), T.StructField("device_id", T.StringType()),
])
KAFKA_SCHEMA = T.StructType([
    T.StructField("key", T.BinaryType()), T.StructField("value", T.BinaryType()),
    T.StructField("topic", T.StringType()), T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()), T.StructField("timestamp", T.TimestampType()),
    T.StructField("timestampType", T.IntegerType()),
])
EXACT_STD_10 = ["115.00", "85.00", "115.00", "85.00"] + ["100.00"] * 6  # mean 100, sample std 10


class StubRegistry:
    """Writer schemas by id, like SchemaRegistry.schema_by_id (no HTTP)."""

    def __init__(self, schemas):
        self.schemas = schemas

    def schema_by_id(self, schema_id):
        return self.schemas.get(schema_id)


def micros(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(microseconds=1)


def payment(card: str, n: int, seconds: int, channel: str, city: str, amount: str, **extra) -> dict:
    customer, pan, _ = CARDS[card]
    country, currency = CITY[city]
    record = {
        "transaction_id": f"tx-{card}-{n:02d}", "event_time": T0 + timedelta(seconds=seconds), "card_pan": pan,
        "customer_id": customer, "merchant_id": "M0001", "mcc": "5411", "channel": channel, "city": city,
        "country": country, "latitude": 0.0, "longitude": 0.0, "amount": amount, "currency": currency,
        "status": "APPROVED", "is_fraud_injected": False, "fraud_type_injected": None,
        "anomaly_type_injected": None, "device_id": None,
    }
    return {"card": card, "record": record, "arrival": seconds + 1, "schema_id": 2, "outcome": "VALID", **extra}


def scenario() -> list[dict]:
    messages = []
    for n in range(1, 7):  # A: 6 ECOM payments, 1 min apart, the first 3 written with v1
        messages.append(payment("A", n, 60 * (n - 1), "ECOM", "Casablanca", "50.00", schema_id=1 if n <= 3 else 2))
    messages += [payment("B", 1, 0, "POS", "Casablanca", "200.00"), payment("B", 2, 3600, "POS", "Paris", "30.00"),
                 payment("B", 3, 7200, "ATM", "Paris", "50.00")]
    for n, amount in enumerate(EXACT_STD_10 + ["500.00", "130.00"], start=1):
        messages.append(payment("C", n, 3600 * (n - 1), "POS", "Casablanca", amount))
    for n in range(1, 5):
        messages.append(payment("D", n, 1000 + 60 * (n - 1), "ECOM", "Casablanca", "20.00"))
    messages.append(payment("D", 5, 1200, "ECOM", "Casablanca", "0.00", outcome="REJECTED"))
    resent = payment("D", 4, 1180, "ECOM", "Casablanca", "20.00", outcome="DUPLICATE")
    resent["arrival"] = 2500  # same message sent again, 22 minutes later
    messages.append(resent)
    for arrival, value in ((500, b'{"transaction_id": "not-avro"}'),
                           (2000, b"\x00" + struct.pack(">I", UNKNOWN_ID) + b"\x00\x00"),
                           (5000, b"\x00" + struct.pack(">I", 2) + b"\x48ab")):
        messages.append({"card": None, "raw": value, "arrival": arrival, "outcome": "POISON"})
    messages.sort(key=lambda m: (m["arrival"], m["card"] or ""))
    next_offset = defaultdict(int)
    for m in messages:  # offsets in arrival order, per partition (poison on partition 1)
        m["partition"] = CARDS[m["card"]][2] if m["card"] else 1
        m["offset"] = next_offset[m["partition"]]
        next_offset[m["partition"]] += 1
    return messages


MESSAGES = scenario()
NUM_FILES = -(-len(MESSAGES) // FILE_SIZE)


def encode_values(spark) -> list[bytes]:
    """Confluent-framed value of every message (to_avro with the writer schema of its id)."""
    values = {}
    for schema_id, schema_text in ((1, V1), (2, V2)):
        fields = [f["name"] for f in json.loads(schema_text)["fields"]]
        chosen = [(i, m) for i, m in enumerate(MESSAGES) if m.get("schema_id") == schema_id]
        frame = spark.createDataFrame([(i, *[m["record"][f.name] for f in TX_SCHEMA.fields]) for i, m in chosen],
                                      T.StructType([T.StructField("idx", T.IntegerType()), *TX_SCHEMA.fields]))
        for row in frame.select("idx", to_avro(F.struct(*fields), schema_text).alias("avro")).collect():
            values[row["idx"]] = b"\x00" + struct.pack(">I", schema_id) + bytes(row["avro"])
    return [values.get(i, m.get("raw")) for i, m in enumerate(MESSAGES)]


@pytest.fixture(scope="module")
def stream_conf(spark):
    """3 state partitions like the job; 2 rows per Arrow batch: a card's rows reach the
    function in several pandas chunks."""
    wanted = {"spark.sql.shuffle.partitions": "3", "spark.sql.execution.arrow.maxRecordsPerBatch": "2"}
    previous = {key: spark.conf.get(key) for key in wanted}
    for key, value in wanted.items():
        spark.conf.set(key, value)
    yield
    for key, value in previous.items():
        spark.conf.set(key, value)


@pytest.fixture(scope="module")
def source_dir(spark, tmp_path_factory):
    """One Parquet file per FILE_SIZE messages, modification times in arrival order (the
    file source reads the oldest first)."""
    root = tmp_path_factory.mktemp("fraud_stream")
    files = root / "files"
    files.mkdir()
    values = encode_values(spark)
    base = time.time() - 3600
    for start in range(0, len(MESSAGES), FILE_SIZE):
        rows = []
        for m, value in zip(MESSAGES[start:start + FILE_SIZE], values[start:start + FILE_SIZE]):
            key = CARDS[m["card"]][0].encode() if m["card"] else b"poison"
            rows.append((key, bytearray(value), "transactions", m["partition"], m["offset"],
                         T0 + timedelta(seconds=m["arrival"]), 0))
        staging = root / f"staging-{start:03d}"
        spark.createDataFrame(rows, KAFKA_SCHEMA).coalesce(1).write.parquet(str(staging))
        target = files / f"chunk-{start // FILE_SIZE:02d}.parquet"
        os.replace(next(staging.glob("part-*.parquet")), target)
        stamp = base + 10 * (start // FILE_SIZE)
        os.utime(target, (stamp, stamp))
    return files


@dataclass
class Run:
    rows: list
    counters: dict
    totals: RunTotals
    started_us: int


def run_engine(spark, source, checkpoint: Path, name: str, max_files: int | None = None) -> Run:
    reader = spark.readStream.schema(KAFKA_SCHEMA)
    if max_files:
        reader = reader.option("maxFilesPerTrigger", max_files)
    started_us = time.time_ns() // 1000
    engine = build_engine(reader.parquet(str(source)), registry=StubRegistry({1: V1, 2: V2}), reader_schema=V2,
                          schema_ids=[1, 2], alert_schema=ALERT, alert_schema_id=ALERT_ID, salt=SALT,
                          silver=load_silver_rules(), rules=load_fraud_rules(), run_id=RUN_ID)
    query = (engine.records.writeStream.format("memory").queryName(name).outputMode("append")
             .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start())
    query.awaitTermination()
    totals = RunTotals()
    for progress in query.recentProgress:
        totals.add(progress)
    return Run(rows=spark.table(name).collect(), counters=engine.counters.values(), totals=totals,
               started_us=started_us)


@pytest.fixture(scope="module")
def single_run(spark, stream_conf, source_dir, tmp_path_factory):
    return run_engine(spark, source_dir, tmp_path_factory.mktemp("ckpt_all"), "fraud_alerts_all_files")


@pytest.fixture(scope="module")
def file_run(spark, stream_conf, source_dir, tmp_path_factory):
    return run_engine(spark, source_dir, tmp_path_factory.mktemp("ckpt_one"), "fraud_alerts_one_file", max_files=1)


def decoded(spark, run: Run) -> list:
    """Kafka records of the sink -> alert fields, through the platform's own decoder."""
    frame = spark.createDataFrame([(r["key"], bytearray(r["value"])) for r in run.rows],
                                  "key string, value binary")
    result, _ = decode_kafka_values(frame, StubRegistry({ALERT_ID: ALERT}), ALERT)
    return result.select(
        "key", "value", "schema_id", "decode_error",
        *[F.col(f"data.{name}").alias(name) for name in ALERT_FIELDS if name not in TIMES],
        *[F.expr(f"unix_micros(data.{name})").alias(name) for name in TIMES],
    ).collect()


def alert_key(alert: dict) -> tuple:
    """Every field of an alert but the run metadata (run_id, detected_at, engine_version)."""
    return tuple(alert[name] for name in ("alert_id", "transaction_id", "card_token", "customer_id", "rule",
                                          "metric_value", "threshold", "event_time", "source_kafka_timestamp",
                                          "source_partition", "source_offset"))


@pytest.fixture(scope="module")
def expected():
    """process_card called directly on the Silver-valid transactions of each card."""
    rules = load_fraud_rules()
    cards = defaultdict(list)
    for m in MESSAGES:
        if m["outcome"] in ("VALID", "DUPLICATE"):  # a duplicate is Silver-valid content: the engine drops it
            r = m["record"]
            cards[m["card"]].append({
                "transaction_id": r["transaction_id"], "card_token": pan_token(r["card_pan"], SALT),
                "customer_id": r["customer_id"], "event_time_us": micros(r["event_time"]),
                "kafka_timestamp_us": micros(T0 + timedelta(seconds=m["arrival"])),
                "kafka_partition": m["partition"], "kafka_offset": m["offset"], "channel": r["channel"],
                "city": r["city"], "amount": r["amount"], "currency": r["currency"]})
    alerts = []
    for txs in cards.values():
        found, _ = process_card(None, txs, rules)
        alerts += found
    return {(a.alert_id, a.transaction_id, a.card_token, a.customer_id, a.rule, a.metric_value, a.threshold,
             a.event_time_us, a.source_kafka_timestamp_us, a.source_partition, a.source_offset) for a in alerts}


def test_scenario_triggers_the_expected_rules(expected):
    assert NUM_FILES == 10 and len(MESSAGES) == 30
    assert sorted((key[4], key[1]) for key in expected) == [
        (AMOUNT_OUTLIER, "tx-C-11"), (GEO_IMPOSSIBLE, "tx-B-02"), (VELOCITY, "tx-A-05"), (VELOCITY, "tx-A-06")]


def test_streaming_alerts_equal_process_card(spark, single_run, expected):
    alerts = [alert_key(row.asDict()) for row in decoded(spark, single_run)]
    assert len(alerts) == len(set(alerts)) == len(expected)
    assert set(alerts) == expected
    assert single_run.totals.batches == 1


def test_same_alerts_with_one_file_per_micro_batch(spark, single_run, file_run, expected):
    assert file_run.totals.batches == NUM_FILES  # the card state is carried across 10 micro-batches
    assert {alert_key(r.asDict()) for r in decoded(spark, file_run)} == expected
    assert {alert_key(r.asDict()) for r in decoded(spark, single_run)} == expected


@pytest.mark.parametrize("which", ["single_run", "file_run"])
def test_duplicate_rejected_and_poison_never_reach_the_rules(request, which):
    run = request.getfixturevalue(which)
    assert run.counters == {"processed": 25, "duplicates_ignored": 1, "geo_unknown_city": 0}
    metrics = run.totals.metrics
    assert (metrics["input.messages"], metrics["input.poison"], metrics["input.rejected"],
            metrics["input.valid"]) == (30, 3, 1, 26)
    assert run.totals.input_rows == 30
    assert (metrics["alerts.alerts"], metrics[f"alerts.{VELOCITY}"], metrics[f"alerts.{AMOUNT_OUTLIER}"],
            metrics[f"alerts.{GEO_IMPOSSIBLE}"]) == (4, 2, 1, 1)
    customer_d = CARDS["D"][0]
    assert not [r for r in run.rows if r["key"] == pan_token(CARDS["D"][1], SALT)], f"alert on {customer_d}"


def test_engine_output_is_not_nullable_like_the_avro_contract(spark, stream_conf, source_dir):
    """Every Avro field is required (no union): the analysed Spark schema says the same,
    so to_avro has no nullable column to warn about (AvroSerializer) and no null to hit."""
    engine = build_engine(spark.readStream.schema(KAFKA_SCHEMA).parquet(str(source_dir)),
                          registry=StubRegistry({1: V1, 2: V2}), reader_schema=V2, schema_ids=[1, 2],
                          alert_schema=ALERT, alert_schema_id=ALERT_ID, salt=SALT, silver=load_silver_rules(),
                          rules=load_fraud_rules(), run_id=RUN_ID)
    assert [(f.name, f.nullable) for f in engine.alerts.schema.fields] == [(c, False) for c in ENGINE_COLUMNS]
    record = engine.alerts.select(alert_struct(RUN_ID, "1.0.0").alias("r")).schema["r"]
    assert not record.nullable
    assert [(f.name, f.nullable) for f in record.dataType.fields] == [(name, False) for name in ALERT_FIELDS]
    assert engine.records.columns == ["key", "value"] and not engine.records.schema["key"].nullable


def test_state_store_has_one_row_per_card(file_run):
    assert file_run.totals.state_rows == len(CARDS)  # poison and rejected rows have no state
    assert file_run.totals.state_memory_bytes > 0


def test_alert_messages_are_confluent_framed_and_decodable(spark, single_run):
    rules = load_fraud_rules()
    rows = decoded(spark, single_run)
    assert rows
    for row in rows:
        value = bytes(row["value"])
        assert value[0] == 0 and int.from_bytes(value[1:5], "big") == ALERT_ID
        assert row["decode_error"] is None and row["schema_id"] == ALERT_ID
        assert row["key"] == row["card_token"]  # Kafka key = card_token
        assert (row["run_id"], row["engine_version"]) == (RUN_ID, rules.engine_version)
        assert single_run.started_us <= row["detected_at"] <= time.time_ns() // 1000


def test_no_pan_in_the_alerts(spark, single_run):
    pans = [pan for _, pan, _ in CARDS.values()]
    long_digits = re.compile(r"(?<![0-9])[0-9]{13,19}(?![0-9])")
    hashes = ("alert_id", "card_token")  # SHA-256 in hex: may hold 13 digits in a row by chance
    for row in decoded(spark, single_run):
        assert not any(pan.encode() in bytes(row["value"]) for pan in pans)
        values = row.asDict()
        assert all(re.fullmatch(r"[0-9a-f]{64}", values[name]) for name in hashes)
        texts = [v for k, v in values.items() if isinstance(v, str) and k not in hashes]
        assert not any(long_digits.search(text) for text in texts)
