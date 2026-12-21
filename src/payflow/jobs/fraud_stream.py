"""Streaming fraud engine: Kafka 'transactions' -> rules -> Kafka 'fraud-alerts'.

ONE Structured Streaming query, Kafka to Kafka (the lake is not used):

  1. decode every message with its writer schema. The ids of every version of
     transactions-value are PRE-LOADED at start-up (decode_kafka_values(schema_ids=)):
     a streaming DataFrame cannot be looked at first. The PAN is only read inside the
     expression of card_token (pan_token, same salt as Bronze/Silver: same token) and
     never becomes a column;
  2. Silver classification, reused (classification.typed_amount, rule_reasons): POISON
     (not decoded) and REJECTED (a data rule fails) are counted and dropped, VALID goes
     to the engine. A duplicate is VALID here: the engine drops it (CardState.recent_ids),
     the first occurrence wins, like in Silver;
  3. groupBy(card_token).applyInPandasWithState(append, NoTimeout) calls
     rules.process_card on the card's rows of the micro-batch, the card's state being
     carried from one batch to the next (HDFS-backed state store; checkpoint on a local
     Docker volume, never s3a);
  4. one Avro record per alert (schema of subject fraud-alerts-value, its id read at
     start-up), Confluent framing (byte 0 + 4-byte big-endian schema id + Avro body),
     Kafka key = card_token.

Delivery: at-least-once (Kafka sink). After a crash, the replayed micro-batch may send
an alert twice: same alert_id (sha256(transaction_id|rule)), counted by the evaluation.

    --mode replay  whole topic from the earliest offset, trigger availableNow; checkpoint
                   /checkpoints/fraud-<run_id> (a new run starts from scratch; the
                   --run-id of an unfinished run resumes it)
    --mode live    new messages only (latest offset at the very first start), trigger
                   every 5 s; checkpoint /checkpoints/fraud-live (resumed at each start)

Logs: ASCII, counts only (never a PAN, a token, an amount or the salt).
pyspark is imported inside the functions only: the helpers are tested on the host.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from payflow.common import settings
from payflow.common.avro_decode import DecodeInfo, decode_kafka_values
from payflow.common.classification import check_rejection_codes, rule_reasons, typed_amount
from payflow.common.pii import CONFLUENT_MAGIC_BYTE, pan_token_col
from payflow.common.schema_registry import SchemaRegistry
from payflow.common.settings import SilverRules, load_silver_rules
from payflow.common.spark_session import create_spark, fail, log
# The alert contract (topic, subject, schema check) lives with the alert, in payflow.fraud.alert.
from payflow.fraud.alert import ALERT_FIELDS, ALERT_SUBJECT, ALERT_TOPIC, RULES, RUN_ID_PATTERN, Alert, check_alert_schema
from payflow.fraud.config import FraudRules, load_fraud_rules
from payflow.fraud.rules import STATE_DDL, TX_FIELDS, process_card

APP_NAME = "payflow-fraud-stream"
CHECKPOINT_ROOT = os.environ.get("PAYFLOW_FRAUD_CHECKPOINT_ROOT", "/checkpoints")
LIVE_TRIGGER = "5 seconds"
PROGRESS_POLL_SECONDS = 10
MODES = ("replay", "live")
RUN_ID = RUN_ID_PATTERN  # defined in payflow.fraud.alert (shared with fraud-dump and fraud-eval)

# Settings of THIS job only, on top of spark-defaults.conf (the other jobs keep theirs).
JOB_CONF = {
    # = partitions of the state store: fixed in the checkpoint by its first run.
    "spark.sql.shuffle.partitions": "3",
    "spark.ui.enabled": "false",  # the salt is a literal of the plan (pii.pan_token_col)
    # Rows per Arrow batch sent to the Python worker (bounds its memory).
    "spark.sql.execution.arrow.maxRecordsPerBatch": "2000",
    # The default provider, named: the state lives in the executor memory and in
    # delta/snapshot files of the checkpoint (no RocksDB).
    "spark.sql.streaming.stateStore.providerClass":
        "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
}

POISON, REJECTED, VALID = "POISON", "REJECTED", "VALID"
# Business fields read from the decoded message (the PAN is NOT one of them).
DATA_FIELDS = ("transaction_id", "event_time", "customer_id", "merchant_id", "channel", "city", "country",
               "amount", "currency", "status")
# Output of the engine (applyInPandasWithState): every field NOT NULL, like every field
# of the Avro contract (no union). Catalyst nullability = Avro nullability: to_avro has
# nothing to warn about, and a null could not even be represented.
ENGINE_OUTPUT = (
    ("alert_id", "string"), ("transaction_id", "string"), ("card_token", "string"), ("customer_id", "string"),
    ("rule", "string"), ("metric_value", "double"), ("threshold", "double"), ("event_time_us", "bigint"),
    ("source_kafka_timestamp_us", "bigint"), ("source_partition", "int"), ("source_offset", "bigint"),
    ("detected_at_us", "bigint"),
)
ENGINE_COLUMNS = tuple(name for name, _ in ENGINE_OUTPUT)


# ---------------------------------------------------------------------------
# Pure helpers (host tests: tests/fraud/test_fraud_stream_helpers.py)
# ---------------------------------------------------------------------------
def new_run_id(mode: str, now: datetime | None = None) -> str:
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    return f"{mode}-{stamp}"


def checkpoint_path(mode: str, run_id: str, root: str = CHECKPOINT_ROOT) -> str:
    """replay: one checkpoint per run (a new run reads the topic again from the start);
    live: one checkpoint for every start (it resumes where it stopped)."""
    if mode not in MODES:
        raise ValueError(f"unknown mode {mode!r}, expected one of {MODES}")
    if not RUN_ID.match(run_id) or not run_id.startswith(f"{mode}-"):
        raise ValueError(f"run id {run_id!r} must look like {mode}-YYYYMMDDTHHMMSSZ")
    return f"{root}/fraud-{run_id}" if mode == "replay" else f"{root}/fraud-live"


def confluent_header_hex(schema_id: int) -> str:
    """Confluent header in hex: magic byte 0, then the schema id on 4 bytes, big-endian."""
    if not 0 <= int(schema_id) <= 2**31 - 1:
        raise ValueError(f"schema id out of range: {schema_id}")
    return f"{CONFLUENT_MAGIC_BYTE:02x}{int(schema_id):08x}"


def alert_row(alert: Alert, detected_at_us: int) -> tuple:
    """One output row of the engine, in ENGINE_COLUMNS order. Every value is required."""
    row = (alert.alert_id, alert.transaction_id, alert.card_token, alert.customer_id, alert.rule,
           alert.metric_value, alert.threshold, alert.event_time_us, alert.source_kafka_timestamp_us,
           alert.source_partition, alert.source_offset, int(detected_at_us))
    missing = [name for name, value in zip(ENGINE_COLUMNS, row) if value is None]
    if missing:
        raise ValueError(f"{alert.rule} alert without {missing}: refused (the Avro contract has no null)")
    return row


@dataclass
class RunTotals:
    """Sum of the progress reports of one run (StreamingQuery.recentProgress, dicts).

    A report counts once (batchId); reports without input rows are skipped (idle
    reports of the live trigger: with NoTimeout and no watermark, a micro-batch only
    runs when there is input)."""

    batches: int = 0
    input_rows: int = 0
    metrics: Counter = field(default_factory=Counter)  # "input.poison", "alerts.VELOCITY", ...
    state_rows: int = 0
    state_rows_max: int = 0
    state_memory_bytes: int = 0
    state_memory_max: int = 0
    seen: set = field(default_factory=set)

    def add(self, progress: Mapping[str, Any]) -> str | None:
        """Account for one report; returns the log line of a new batch, else None."""
        rows = int(progress.get("numInputRows") or 0)
        batch_id = progress.get("batchId")
        if rows == 0 or batch_id in self.seen:
            return None
        self.seen.add(batch_id)
        self.batches += 1
        self.input_rows += rows
        batch: Counter = Counter()
        for name, values in (progress.get("observedMetrics") or {}).items():
            for key, value in (values or {}).items():
                batch[f"{name}.{key}"] += int(value or 0)  # sum() of an empty batch is null
        self.metrics.update(batch)
        operators = progress.get("stateOperators") or []
        if operators:
            self.state_rows = int(operators[0].get("numRowsTotal") or 0)
            self.state_memory_bytes = int(operators[0].get("memoryUsedBytes") or 0)
            self.state_rows_max = max(self.state_rows_max, self.state_rows)
            self.state_memory_max = max(self.state_memory_max, self.state_memory_bytes)
        per_rule = ", ".join(f"{rule} {batch[f'alerts.{rule}']}" for rule in RULES)
        return (f"batch {batch_id}: {rows} messages | poison {batch['input.poison']}, rejected "
                f"{batch['input.rejected']}, valid {batch['input.valid']} | alerts {batch['alerts.alerts']} "
                f"({per_rule}) | state {self.state_rows} rows, {self.state_memory_bytes} bytes")


# ---------------------------------------------------------------------------
# Spark part
# ---------------------------------------------------------------------------
@dataclass
class EngineCounters:
    """process_card counters, summed over the Python workers (Spark accumulators: read
    on the driver; a retried task would add its count twice)."""

    processed: Any
    duplicates_ignored: Any
    geo_unknown_city: Any

    @classmethod
    def create(cls, spark_context) -> EngineCounters:
        return cls(spark_context.accumulator(0), spark_context.accumulator(0), spark_context.accumulator(0))

    def add(self, stats: Mapping[str, int]) -> None:
        self.processed.add(int(stats.get("processed", 0)))
        self.duplicates_ignored.add(int(stats.get("duplicates_ignored", 0)))
        self.geo_unknown_city.add(int(stats.get("geo_unknown_city", 0)))

    def values(self) -> dict[str, int]:
        return {"processed": self.processed.value, "duplicates_ignored": self.duplicates_ignored.value,
                "geo_unknown_city": self.geo_unknown_city.value}


def engine_output_schema():
    from pyspark.sql import types as T

    kinds = {"string": T.StringType(), "double": T.DoubleType(), "bigint": T.LongType(), "int": T.IntegerType()}
    return T.StructType([T.StructField(name, kinds[kind], nullable=False) for name, kind in ENGINE_OUTPUT])


def classify_messages(source, registry, reader_schema: str, schema_ids: Sequence[int], salt: str,
                      silver: SilverRules):
    """Kafka rows (key, value, topic, partition, offset, timestamp) -> one row per message
    with its outcome (POISON, REJECTED, VALID) and Bronze-like columns. No PAN column."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    decoded, info = decode_kafka_values(source, registry, reader_schema, schema_ids=schema_ids)
    pan = F.col(f"data.{settings.PAN_FIELD}")
    bronze_like = decoded.select(
        *[F.col(f"data.{name}").alias(name) for name in DATA_FIELDS],
        pan_token_col(pan, salt).alias("card_token"),
        F.when(F.col("decode_error").isNull(), F.lit("OK")).otherwise(F.lit("DECODE_ERROR")).alias("decode_status"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    # Same guard as Bronze: never carry the PAN or the raw message any further.
    leaked = sorted(settings.FORBIDDEN_COLUMNS & {c.lower() for c in bronze_like.columns})
    nested = [f.name for f in bronze_like.schema.fields if isinstance(f.dataType, StructType)]
    if leaked or nested:
        raise RuntimeError(f"refusing to go on: forbidden columns {leaked}, nested columns {nested}")

    typed = bronze_like.withColumn("amount", typed_amount(bronze_like.schema))
    # Same decision as classification.classify(): not decoded (or the struct of nulls
    # of a PERMISSIVE from_avro) -> DECODE_ERROR, else the data rules of Silver.
    decoded_ok = (F.col("decode_status") == "OK") & F.col("transaction_id").isNotNull()
    outcome = (F.when(~decoded_ok, F.lit(POISON))
               .when(F.size(rule_reasons(silver)) > 0, F.lit(REJECTED))
               .otherwise(F.lit(VALID)))
    return typed.withColumn("outcome", outcome), info


def engine_input(classified):
    """VALID rows only, with exactly the keys of rules.TX_FIELDS (times in microseconds,
    amount as the decimal(12,2) text of Silver)."""
    from pyspark.sql import functions as F

    frame = classified.where(F.col("outcome") == VALID).select(
        "transaction_id", "card_token", "customer_id",
        F.expr("unix_micros(event_time)").alias("event_time_us"),
        F.expr("unix_micros(kafka_timestamp)").alias("kafka_timestamp_us"),
        "kafka_partition", "kafka_offset", "channel", "city",
        F.col("amount").cast("string").alias("amount"), "currency",
    )
    if tuple(frame.columns) != TX_FIELDS:
        raise RuntimeError(f"engine input {frame.columns} differs from rules.TX_FIELDS {TX_FIELDS}")
    return frame


def card_function(rules: FraudRules, counters: EngineCounters):
    """Function of applyInPandasWithState: all the card's rows of the micro-batch (one
    or more pandas chunks of at most maxRecordsPerBatch rows) -> its alerts."""

    def on_card(key, frames, state):
        import pandas as pd

        transactions = [row for frame in frames for row in frame.to_dict("records")]
        stats: Counter = Counter()
        alerts, new_state = process_card(state.get if state.exists else None, transactions, rules, stats)
        state.update(new_state.to_row())
        counters.add(stats)
        if alerts:
            detected_at_us = time.time_ns() // 1000
            yield pd.DataFrame([alert_row(a, detected_at_us) for a in alerts], columns=list(ENGINE_COLUMNS))

    return on_card


def alert_struct(run_id: str, engine_version: str):
    """Avro record of one alert: field names and order of the contract (ALERT_FIELDS).
    Microsecond longs for the timestamp-micros fields (exact, no conversion)."""
    from pyspark.sql import functions as F

    columns = {
        "alert_id": F.col("alert_id"), "run_id": F.lit(run_id), "transaction_id": F.col("transaction_id"),
        "card_token": F.col("card_token"), "customer_id": F.col("customer_id"), "rule": F.col("rule"),
        "metric_value": F.col("metric_value"), "threshold": F.col("threshold"),
        "event_time": F.col("event_time_us"), "source_kafka_timestamp": F.col("source_kafka_timestamp_us"),
        "source_partition": F.col("source_partition"), "source_offset": F.col("source_offset"),
        "detected_at": F.col("detected_at_us"), "engine_version": F.lit(engine_version),
    }
    if tuple(columns) != ALERT_FIELDS:
        raise RuntimeError(f"alert record {tuple(columns)} differs from the contract {ALERT_FIELDS}")
    return F.struct(*[column.alias(name) for name, column in columns.items()])


@dataclass
class Engine:
    records: Any  # streaming DataFrame (key string, value binary): the Kafka sink input
    alerts: Any   # streaming DataFrame of the engine output (ENGINE_COLUMNS, NOT NULL), before encoding
    counters: EngineCounters
    decode_info: DecodeInfo


def build_engine(source, *, registry, reader_schema: str, schema_ids: Sequence[int], alert_schema: str,
                 alert_schema_id: int, salt: str, silver: SilverRules, rules: FraudRules, run_id: str) -> Engine:
    """The whole query minus its source and sink (the tests feed files, a memory sink)."""
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import to_avro
    from pyspark.sql.streaming.state import GroupStateTimeout

    classified, info = classify_messages(source, registry, reader_schema, schema_ids, salt, silver)
    observed_input = classified.observe(
        "input",
        F.count(F.lit(1)).alias("messages"),
        *[F.sum(F.when(F.col("outcome") == name, 1).otherwise(0)).alias(name.lower())
          for name in (POISON, REJECTED, VALID)],
    )
    counters = EngineCounters.create(source.sparkSession.sparkContext)
    alerts = engine_input(observed_input).groupBy("card_token").applyInPandasWithState(
        card_function(rules, counters), engine_output_schema(), STATE_DDL, "append", GroupStateTimeout.NoTimeout)
    observed_alerts = alerts.observe(
        "alerts",
        F.count(F.lit(1)).alias("alerts"),
        *[F.sum(F.when(F.col("rule") == rule, 1).otherwise(0)).alias(rule) for rule in RULES],
    )
    header = F.unhex(F.lit(confluent_header_hex(alert_schema_id)))
    records = observed_alerts.select(
        F.col("card_token").alias("key"),
        F.concat(header, to_avro(alert_struct(run_id, rules.engine_version), alert_schema)).alias("value"),
    )
    return Engine(records=records, alerts=observed_alerts, counters=counters, decode_info=info)


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PayFlow streaming fraud engine (Kafka -> Kafka)")
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--run-id", help="replay-YYYYMMDDTHHMMSSZ to resume an unfinished replay "
                                         "(default: a new run id)")
    parser.add_argument("--duration-s", type=int, default=0,
                        help="live mode: stop after this many seconds (0 = until stopped)")
    return parser.parse_args(argv)


def _interrupt(signum, frame):  # docker stop sends SIGTERM: stop the query cleanly
    raise KeyboardInterrupt


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    run_id = args.run_id or new_run_id(args.mode)
    try:
        checkpoint = checkpoint_path(args.mode, run_id)
    except ValueError as exc:
        fail(str(exc))
    if not os.access(CHECKPOINT_ROOT, os.W_OK):
        fail(f"{CHECKPOINT_ROOT} is not writable (Docker volume fraud_checkpoints, owned by the spark "
             f"user of the image): rebuild the image with .\\pf.ps1 spark-build")

    silver = load_silver_rules()
    check_rejection_codes(silver)
    rules = load_fraud_rules(silver_rules=silver)
    registry = SchemaRegistry(settings.SCHEMA_REGISTRY_URL)
    reader = registry.latest(settings.VALUE_SUBJECT)
    writer_ids = [v.schema_id for v in registry.subject_versions(settings.VALUE_SUBJECT)]
    alert = registry.latest(ALERT_SUBJECT)
    try:
        check_alert_schema(alert.schema)
    except ValueError as exc:
        fail(str(exc))

    spark, salt = create_spark(APP_NAME, conf=JOB_CONF)
    from pyspark.errors import StreamingQueryException

    replay = args.mode == "replay"
    log(f"fraud: mode={args.mode} run_id={run_id} checkpoint={checkpoint} engine_version={rules.engine_version}")
    log(f"fraud: source={settings.TOPIC} (reader {settings.VALUE_SUBJECT} v{reader.version}, writer ids "
        f"{writer_ids}, startingOffsets={'earliest' if replay else 'latest'}, maxOffsetsPerTrigger="
        f"{settings.MAX_OFFSETS_PER_TRIGGER}) -> sink={ALERT_TOPIC} ({ALERT_SUBJECT} v{alert.version}, "
        f"schema id {alert.schema_id}), trigger={'availableNow' if replay else LIVE_TRIGGER}")

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("subscribe", settings.TOPIC)
        .option("startingOffsets", "earliest" if replay else "latest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", settings.MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    engine = build_engine(source, registry=registry, reader_schema=reader.schema, schema_ids=writer_ids,
                          alert_schema=alert.schema, alert_schema_id=alert.schema_id, salt=salt, silver=silver,
                          rules=rules, run_id=run_id)
    writer = (
        engine.records.writeStream.queryName(f"fraud_{args.mode}")
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("topic", ALERT_TOPIC)
        .option("kafka.acks", "all")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
    )
    writer = writer.trigger(availableNow=True) if replay else writer.trigger(processingTime=LIVE_TRIGGER)

    signal.signal(signal.SIGTERM, _interrupt)
    totals = RunTotals()
    stopped_by = "end of the available data" if replay else "stop"
    query = writer.start()
    deadline = time.monotonic() + args.duration_s if (not replay and args.duration_s > 0) else None
    try:
        while True:
            finished = query.awaitTermination(PROGRESS_POLL_SECONDS)
            for progress in query.recentProgress:
                line = totals.add(progress)
                if line:
                    log(line)
            if finished:
                break
            if deadline is not None and time.monotonic() >= deadline:
                stopped_by = f"duration reached ({args.duration_s} s)"
                query.stop()
                break
    except KeyboardInterrupt:
        stopped_by = "interrupted (offsets and state stay in the checkpoint)"
        query.stop()
    except StreamingQueryException as exc:
        # The message of a streaming failure never contains row values.
        fail(f"fraud stream failed: {str(exc).splitlines()[0]}", exit_code=1)
    for progress in query.recentProgress:
        line = totals.add(progress)
        if line:
            log(line)

    counts = engine.counters.values()
    metric = totals.metrics
    per_rule = " | ".join(f"{rule} {metric[f'alerts.{rule}']}" for rule in RULES)
    log("-------------------- fraud summary --------------------")
    log(f"run               : {run_id} ({stopped_by}), checkpoint {checkpoint}")
    log(f"input             : numInputRows {totals.input_rows} in {totals.batches} batch(es)")
    log(f"classification    : poison ignored {metric['input.poison']}, rejected by the Silver rules "
        f"{metric['input.rejected']}, valid {metric['input.valid']}")
    log(f"engine            : valid transactions processed {counts['processed']}, duplicates ignored "
        f"{counts['duplicates_ignored']}, card-present payment in an unknown city {counts['geo_unknown_city']}")
    log(f"alerts            : {metric['alerts.alerts']} -> {ALERT_TOPIC} (schema id {alert.schema_id}) | {per_rule}")
    log(f"state store       : {totals.state_rows} rows (max {totals.state_rows_max}), memoryUsedBytes "
        f"{totals.state_memory_bytes} (max {totals.state_memory_max})")
    checks = {
        "messages = numInputRows": metric["input.messages"] == totals.input_rows,
        "poison + rejected + valid = messages":
            metric["input.poison"] + metric["input.rejected"] + metric["input.valid"] == metric["input.messages"],
        "processed + duplicates = valid": counts["processed"] + counts["duplicates_ignored"] == metric["input.valid"],
    }
    log("consistency       : " + ", ".join(f"{name} {'OK' if ok else 'MISMATCH'}" for name, ok in checks.items()))
    spark.stop()


if __name__ == "__main__":
    # spark-submit runs this file as __main__: go through the package, so that the
    # function shipped to the Python workers (card_function, EngineCounters...) is
    # pickled by reference to payflow.jobs.fraud_stream, importable in every worker.
    from payflow.jobs.fraud_stream import main as package_main

    package_main(sys.argv[1:])
