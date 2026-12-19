"""Shared Silver classification: every Bronze row gets exactly ONE outcome.

    VALID      -> s3a://silver/transactions                (MERGE on transaction_id)
    REJECTED   -> s3a://quarantine/transactions_rejected    (MERGE on bronze_record_id)
    DUPLICATE  -> s3a://quarantine/transactions_duplicates  (MERGE on bronze_record_id)

Used by silver_transform (Silver + quarantine) AND quarantine_backfill (quarantine
only): one code, so the two jobs can never classify a row differently.

Order of the decisions for one Bronze row (key = kafka topic-partition-offset):
  1. not decoded (decode_status != OK, or OK without its required transaction_id:
     the PERMISSIVE struct-of-nulls of from_avro)    -> REJECTED [DECODE_ERROR]
  2. decoded, at least one data rule fails           -> REJECTED [the failed rules]
  3. decoded and clean: among the clean rows sharing a transaction_id, the first
     one by (kafka_timestamp, kafka_partition, kafka_offset) is VALID, the later
     ones are DUPLICATE with duplicate_of = Bronze key of that VALID row.
Deduplication runs AFTER the rules (step 3 ran it before): a duplicate therefore
always points to a row of silver/transactions, and a corrected re-send of a
rejected event is accepted instead of being dropped as a "duplicate" of a
rejected row. On the step 3 data both orders give the same rows (the 292 copies
are copies of clean events).

pyspark is imported inside the functions only: the constants can be imported by
the host tests (tests/test_silver_config.py) without Spark.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from payflow.common.settings import SilverRules

AMOUNT_TYPE = "decimal(12,2)"
DECODE_ERROR = "DECODE_ERROR"
DUPLICATE_REASON = "DUPLICATE"
REJECTION_STAGE = "SILVER_RULES"  # set by the Silver classification, decode errors included
DEDUP_STAGE = "SILVER_DEDUP"
# Closed-list rules: column -> rejection reason.
RULES_WITH_LIST = {
    "currency": "CURRENCY_NOT_ALLOWED",
    "country": "COUNTRY_NOT_ALLOWED",
    "channel": "CHANNEL_NOT_ALLOWED",
    "status": "STATUS_NOT_ALLOWED",
}
# Every reason this module can produce, in a stable order. Must equal
# rejection_codes of config/silver_rules.yaml (check_rejection_codes).
REJECTION_CODES = (
    "AMOUNT_NOT_POSITIVE", *RULES_WITH_LIST.values(), "MERCHANT_MISSING", "EVENT_TIME_IN_FUTURE", DECODE_ERROR,
)

# Curated Silver contract (explicit: a new Bronze column does not leak into Silver).
SILVER_COLUMNS = (
    "transaction_id", "event_time", "event_date", "customer_id", "pan_masked", "pan_token",
    "merchant_id", "mcc", "channel", "city", "country", "latitude", "longitude",
    "amount", "currency", "status", "device_id", "is_late_event",
    "is_fraud_injected", "fraud_type_injected", "anomaly_type_injected",
    "schema_id", "bronze_record_id", "kafka_timestamp", "ingestion_timestamp",
)
# Bronze key and lineage of a quarantined row (decode_status/decode_error are READ
# from Bronze, never recomputed). No raw message: Bronze only keeps its SHA-256.
QUARANTINE_LINEAGE = (
    "bronze_record_id", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "kafka_key",
    "schema_id", "decode_status", "decode_error", "raw_value_sha256", "ingestion_timestamp",
)
# Business columns in their SILVER form (typed amount, masked PAN and token only),
# plus amount_raw: the amount as received, to see the faulty value of a rejection.
QUARANTINE_BUSINESS = (
    "transaction_id", "event_time", "event_date", "customer_id", "pan_masked", "pan_token",
    "merchant_id", "mcc", "channel", "city", "country", "latitude", "longitude",
    "amount", "amount_raw", "currency", "status", "device_id", "is_late_event",
    "is_fraud_injected", "fraud_type_injected", "anomaly_type_injected",
)
RUN_COLUMNS = ("bronze_version", "run_id", "quarantined_at")


@dataclass(frozen=True)
class RunInfo:
    """Metadata written on every quarantined row of one run."""
    run_id: str
    bronze_version: int


def new_run(job: str, bronze_version: int) -> RunInfo:
    """run_id = job name + UTC start time + 8 random hex digits (unique, sortable)."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return RunInfo(run_id=f"{job}-{stamp}-{uuid4().hex[:8]}", bronze_version=bronze_version)


@dataclass
class Classification:
    typed: object       # every Bronze row, typed, with rejection_reasons (persisted)
    valid: object       # SILVER_COLUMNS
    rejected: object    # quarantine/transactions_rejected rows
    duplicates: object  # quarantine/transactions_duplicates rows


def check_rejection_codes(rules: SilverRules) -> None:
    """The YAML list and the code must agree, otherwise GX would accept an unknown
    reason or reject a valid one: stop before any work."""
    if set(rules.rejection_codes) != set(REJECTION_CODES):
        raise ValueError(f"rejection_codes of config/silver_rules.yaml {sorted(rules.rejection_codes)} differ from "
                         f"the reasons the Silver code can produce {sorted(REJECTION_CODES)}")


def bronze_key_col():
    """Bronze key of a row: '<topic>-<partition>-<offset>' (unique per Kafka message)."""
    from pyspark.sql import functions as F

    return F.concat_ws("-", "kafka_topic", "kafka_partition", "kafka_offset")


def typed_amount(bronze_schema):
    """amount -> decimal(12,2) according to its REAL type in Bronze (Avro string today)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StringType

    dtype = bronze_schema["amount"].dataType
    if isinstance(dtype, StringType):
        return F.expr(f"try_cast(amount AS {AMOUNT_TYPE})")  # null if not a number
    if isinstance(dtype, DecimalType):
        return F.col("amount").cast(AMOUNT_TYPE)
    raise ValueError(f"unexpected type for amount in Bronze: {dtype.simpleString()} (expected string or decimal, never float)")


def rule_reasons(rules: SilverRules):
    """array<string> of the data rules that fail (empty array = clean row)."""
    from pyspark.sql import functions as F

    def outside(column: str, values: tuple[str, ...]):
        return ~F.coalesce(F.col(column).isin(list(values)), F.lit(False))  # null is outside

    future_limit = F.col("kafka_timestamp") + F.expr(f"INTERVAL {rules.future_tolerance_minutes} MINUTES")
    minimum = F.lit(rules.amount_min_exclusive)
    checks = [
        F.when(F.col("amount").isNull() | (F.col("amount") <= minimum), F.lit("AMOUNT_NOT_POSITIVE")),
        *[F.when(outside(column, rules.allowed_values[column]), F.lit(reason)) for column, reason in RULES_WITH_LIST.items()],
        F.when(F.col("merchant_id").isNull() | (F.trim(F.col("merchant_id")) == ""), F.lit("MERCHANT_MISSING")),
        F.when(F.col("event_time") > future_limit, F.lit("EVENT_TIME_IN_FUTURE")),
    ]
    return F.array_compact(F.array(*checks))


def classify(bronze, rules: SilverRules, run: RunInfo) -> Classification:
    """Bronze DataFrame -> the three outcomes. Pure transformation (no I/O): the
    same function is unit-tested on hand-made rows (tests/spark)."""
    from pyspark import StorageLevel
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    decoded_ok = (F.col("decode_status") == "OK") & F.col("transaction_id").isNotNull()
    late_limit = F.col("kafka_timestamp") - F.expr(f"INTERVAL {rules.late_threshold_minutes} MINUTES")
    typed = (
        bronze.withColumn("bronze_record_id", bronze_key_col())
        .withColumn("decoded_ok", decoded_ok)
        .withColumn("amount_raw", F.col("amount"))
        .withColumn("amount", typed_amount(bronze.schema))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("is_late_event", F.coalesce(F.col("event_time") < late_limit, F.lit(False)))
        .withColumn("rejection_reasons",
                    F.when(F.col("decoded_ok"), rule_reasons(rules)).otherwise(F.array(F.lit(DECODE_ERROR))))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    clean = typed.where(F.size("rejection_reasons") == 0)
    first_seen = Window.partitionBy("transaction_id").orderBy("kafka_timestamp", "kafka_partition", "kafka_offset")
    whole_group = first_seen.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    ranked = (clean.withColumn("occurrence", F.row_number().over(first_seen))
              .withColumn("duplicate_of", F.first("bronze_record_id").over(whole_group)))

    run_columns = [
        F.lit(run.bronze_version).cast("long").alias("bronze_version"),
        F.lit(run.run_id).alias("run_id"),
        F.current_timestamp().alias("quarantined_at"),  # one value per query; kept by later insert-only MERGEs
    ]
    valid = ranked.where(F.col("occurrence") == 1).select(*SILVER_COLUMNS)
    duplicates = ranked.where(F.col("occurrence") > 1).select(
        *QUARANTINE_LINEAGE, *QUARANTINE_BUSINESS, "duplicate_of",
        F.lit(DUPLICATE_REASON).alias("reason"), F.lit(DEDUP_STAGE).alias("rejection_stage"), *run_columns,
    )
    rejected = typed.where(F.size("rejection_reasons") > 0).select(
        *QUARANTINE_LINEAGE, *QUARANTINE_BUSINESS, "rejection_reasons",
        F.lit(REJECTION_STAGE).alias("rejection_stage"), *run_columns,
    )
    return Classification(typed=typed, valid=valid, rejected=rejected, duplicates=duplicates)


def merge_insert_only(spark, frame, path: str, key: str, partition_by: str | None = None) -> int:
    """MERGE frame INTO the Delta table at path ON key: insert the new keys only
    (an existing row is never rewritten, so a second run adds nothing). Creates the
    empty table on the first run. Returns the number of inserted rows."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        writer = frame.limit(0).write.format("delta")
        (writer.partitionBy(partition_by) if partition_by else writer).save(path)
    target = DeltaTable.forPath(spark, path)
    version_before = target.history(1).select("version").collect()[0][0]
    (target.alias("t").merge(frame.alias("s"), f"t.{key} = s.{key}")
     .whenNotMatchedInsertAll().execute())
    last = target.history(1).select("version", "operation", "operationMetrics").collect()[0]
    if last["version"] == version_before or last["operation"] != "MERGE":
        return 0  # nothing committed: no new key
    return int((last["operationMetrics"] or {}).get("numTargetRowsInserted", 0))


def read_bronze_snapshot(spark, path: str):
    """(version, DataFrame) of Bronze read AT that version: every row of one run comes
    from the same snapshot, and bronze_version tells which one."""
    from payflow.common.lake import latest_version

    version = latest_version(spark, path)
    return version, spark.read.format("delta").option("versionAsOf", version).load(path)
