"""Silver: Bronze -> s3a://silver/transactions (valid) + s3a://silver/transactions_rejected.

Batch job, safe to re-run (both outputs are insert-only MERGEs on a stable key).

1. Typing: amount (Avro string) -> decimal(12,2), never a float; event_date from
   event_time (UTC session).
2. Rules on the DATA only (the *_injected labels are never read by a rule):
       AMOUNT_NOT_POSITIVE    amount null, not a number, or <= 0
       CURRENCY_NOT_ALLOWED   currency not in the closed list
       COUNTRY_NOT_ALLOWED    country not in the closed list (ISO-2)
       CHANNEL_NOT_ALLOWED    channel not in the closed list
       STATUS_NOT_ALLOWED     status not in the closed list
       MERCHANT_MISSING       merchant_id null or blank
       EVENT_TIME_IN_FUTURE   event_time > kafka_timestamp + future tolerance
       DECODE_ERROR           the Kafka message could not be decoded (Bronze), or a
                              Bronze row without its required transaction_id
   -> rejection_reasons array<string>; thresholds and lists: config/silver_rules.yaml.
3. Late events are NOT rejected: is_late_event = event_time < kafka_timestamp - threshold.
4. Deduplication by transaction_id: the first occurrence wins, ordered by
   (kafka_timestamp, kafka_partition, kafka_offset).
5. MERGE INTO silver/transactions on transaction_id (whenNotMatchedInsertAll) and
   into silver/transactions_rejected on bronze_record_id = topic-partition-offset.
6. Report: counts, then "detector x injected label" with false positives/negatives.
"""

from __future__ import annotations

from payflow.common import settings
from payflow.common.settings import SilverRules, load_silver_rules
from payflow.common.spark_session import create_spark, fail, log

AMOUNT_TYPE = "decimal(12,2)"

RULES_WITH_LIST = {  # column -> rejection reason
    "currency": "CURRENCY_NOT_ALLOWED",
    "country": "COUNTRY_NOT_ALLOWED",
    "channel": "CHANNEL_NOT_ALLOWED",
    "status": "STATUS_NOT_ALLOWED",
}
DETECTORS = (
    "AMOUNT_NOT_POSITIVE", "CURRENCY_NOT_ALLOWED", "COUNTRY_NOT_ALLOWED", "CHANNEL_NOT_ALLOWED",
    "STATUS_NOT_ALLOWED", "MERCHANT_MISSING", "EVENT_TIME_IN_FUTURE", "DECODE_ERROR", "DUPLICATE", "LATE",
)
# Which detector should catch which injected label (measurement only).
EXPECTED_DETECTOR = {
    "NON_POSITIVE_AMOUNT": "AMOUNT_NOT_POSITIVE",
    "INVALID_CURRENCY": "CURRENCY_NOT_ALLOWED",
    "INVALID_COUNTRY": "COUNTRY_NOT_ALLOWED",
    "MISSING_MERCHANT": "MERCHANT_MISSING",
    "FUTURE_TIMESTAMP": "EVENT_TIME_IN_FUTURE",
    "DUPLICATE": "DUPLICATE",
    "LATE_EVENT": "LATE",
    "(poison)": "DECODE_ERROR",
}

# Curated Silver contract (explicit: a new Bronze column does not leak into Silver).
SILVER_COLUMNS = (
    "transaction_id", "event_time", "event_date", "customer_id", "pan_masked", "pan_token",
    "merchant_id", "mcc", "channel", "city", "country", "latitude", "longitude",
    "amount", "currency", "status", "device_id", "is_late_event",
    "is_fraud_injected", "fraud_type_injected", "anomaly_type_injected",
    "schema_id", "bronze_record_id", "kafka_timestamp", "ingestion_timestamp",
)


def typed_amount(bronze_schema):
    """amount -> decimal(12,2) according to its REAL type in Bronze (Avro string today)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StringType

    dtype = bronze_schema["amount"].dataType
    if isinstance(dtype, StringType):
        return F.expr(f"try_cast(amount AS {AMOUNT_TYPE})")  # null if not a number
    if isinstance(dtype, DecimalType):
        return F.col("amount").cast(AMOUNT_TYPE)
    fail(f"unexpected type for amount in Bronze: {dtype.simpleString()} (expected string or decimal, never float)")


def rejection_reasons(rules: SilverRules):
    from pyspark.sql import functions as F

    def outside(column: str, values: tuple[str, ...]):
        return ~F.coalesce(F.col(column).isin(list(values)), F.lit(False))

    future_limit = F.col("kafka_timestamp") + F.expr(f"INTERVAL {rules.future_tolerance_minutes} MINUTES")
    checks = [
        F.when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("AMOUNT_NOT_POSITIVE")),
        *[F.when(outside(column, rules.allowed_values[column]), F.lit(reason)) for column, reason in RULES_WITH_LIST.items()],
        F.when(F.col("merchant_id").isNull() | (F.trim(F.col("merchant_id")) == ""), F.lit("MERCHANT_MISSING")),
        F.when(F.col("event_time") > future_limit, F.lit("EVENT_TIME_IN_FUTURE")),
    ]
    return F.array_compact(F.array(*checks))


def merge_insert_only(spark, frame, path: str, key: str, partition_by: str) -> int:
    """MERGE frame INTO the Delta table at path ON key: insert the new keys only.
    Creates the (empty) table on the first run. Returns the number of inserted rows."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        frame.limit(0).write.format("delta").partitionBy(partition_by).save(path)
    target = DeltaTable.forPath(spark, path)
    version_before = target.history(1).select("version").collect()[0][0]
    (target.alias("t").merge(frame.alias("s"), f"t.{key} = s.{key}")
     .whenNotMatchedInsertAll().execute())
    last = target.history(1).select("version", "operation", "operationMetrics").collect()[0]
    if last["version"] == version_before or last["operation"] != "MERGE":
        return 0  # nothing committed: no new key
    return int((last["operationMetrics"] or {}).get("numTargetRowsInserted", 0))


def print_detection_report(checked, undecodable) -> None:
    """'detector x injected label' table + TP / FN / FP per injected type."""
    from pyspark.sql import functions as F

    extra = F.array_compact(F.array(
        F.when(F.col("occurrence") > 1, F.lit("DUPLICATE")),
        F.when(F.col("is_late_event"), F.lit("LATE")),
    ))
    decoded_side = checked.select(
        F.coalesce(F.col("anomaly_type_injected"), F.lit("NONE")).alias("label"),
        F.concat(F.col("rejection_reasons"), extra).alias("detected"),
    )
    undecodable_side = undecodable.select(
        F.when(F.col("kafka_key") == "poison", F.lit("(poison)")).otherwise(F.lit("(undecodable)")).alias("label"),
        F.array(F.lit("DECODE_ERROR")).alias("detected"),
    )
    rows = decoded_side.unionByName(undecodable_side)
    totals = {r["label"]: r["count"] for r in rows.groupBy("label").count().collect()}
    cells = {(r["label"], r["detector"]): r["count"]
             for r in rows.select("label", F.explode("detected").alias("detector"))
             .groupBy("label", "detector").count().collect()}

    short = {"AMOUNT_NOT_POSITIVE": "AMOUNT", "CURRENCY_NOT_ALLOWED": "CURR", "COUNTRY_NOT_ALLOWED": "CTRY",
             "CHANNEL_NOT_ALLOWED": "CHAN", "STATUS_NOT_ALLOWED": "STAT", "MERCHANT_MISSING": "MERCH",
             "EVENT_TIME_IN_FUTURE": "FUTURE", "DECODE_ERROR": "DECODE", "DUPLICATE": "DUP", "LATE": "LATE"}
    labels = sorted(totals, key=lambda name: (name.startswith("("), name != "NONE", name))
    log("detector x injected label (rows = label in the data, columns = what the data-only rules found)")
    log(f"  {'label':<20} {'rows':>7} " + " ".join(f"{short[d]:>6}" for d in DETECTORS))
    for label in labels:
        log(f"  {label:<20} {totals[label]:>7} " + " ".join(f"{cells.get((label, d), 0):>6}" for d in DETECTORS))
    log("per injected type (expected detector): TP = caught, FN = missed, FP = fired on another label")
    log(f"  {'label':<20} {'expected detector':<22} {'labelled':>8} {'TP':>6} {'FN':>6} {'FP':>6}")
    for label, detector in EXPECTED_DETECTOR.items():
        labelled = totals.get(label, 0)
        tp = cells.get((label, detector), 0)
        fp = sum(count for (other, d), count in cells.items() if d == detector and other != label)
        log(f"  {label:<20} {detector:<22} {labelled:>8} {tp:>6} {labelled - tp:>6} {fp:>6}")
    unexpected = [d for d in DETECTORS if d not in EXPECTED_DETECTOR.values()]
    for detector in unexpected:
        fired = sum(count for (_, d), count in cells.items() if d == detector)
        log(f"  {'(no injected type)':<20} {detector:<22} {'-':>8} {'-':>6} {'-':>6} {fired:>6}")


def main() -> None:
    spark, _ = create_spark("payflow-silver-transform")
    from pyspark import StorageLevel
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    rules = load_silver_rules()
    log(f"silver: rules from {settings.SILVER_RULES_FILE}: future > kafka_timestamp + {rules.future_tolerance_minutes} min, "
        f"late < kafka_timestamp - {rules.late_threshold_minutes} min")
    bronze = spark.read.format("delta").load(settings.BRONZE_TRANSACTIONS)
    base = bronze.withColumn("bronze_record_id", F.concat_ws("-", "kafka_topic", "kafka_partition", "kafka_offset"))

    # Decoded = Bronze says OK AND the row has its transaction_id (a required Avro field).
    # Bronze rows written before the PERMISSIVE fix of avro_decode say OK with every
    # field null: they are decode failures. Without this test they would all share the
    # null transaction_id and all but one would be dropped as "duplicates".
    decoded_ok = (F.col("decode_status") == "OK") & F.col("transaction_id").isNotNull()
    first_seen = Window.partitionBy("transaction_id").orderBy("kafka_timestamp", "kafka_partition", "kafka_offset")
    late_limit = F.col("kafka_timestamp") - F.expr(f"INTERVAL {rules.late_threshold_minutes} MINUTES")
    checked = (
        base.where(decoded_ok)
        .withColumn("amount_raw", F.col("amount"))
        .withColumn("amount", typed_amount(bronze.schema))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("occurrence", F.row_number().over(first_seen))
        .withColumn("rejection_reasons", rejection_reasons(rules))
        .withColumn("is_late_event", F.coalesce(F.col("event_time") < late_limit, F.lit(False)))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    undecodable = base.where(~decoded_ok).persist(StorageLevel.MEMORY_AND_DISK)

    first = checked.where(F.col("occurrence") == 1)
    valid = first.where(F.size("rejection_reasons") == 0).select(*SILVER_COLUMNS)
    # Rejected rows keep the Bronze values as received (amount as the original text).
    rejected_columns = [F.col("amount_raw").alias("amount") if c == "amount" else F.col(c) for c in bronze.columns]
    rejected = (
        first.where(F.size("rejection_reasons") > 0)
        .select(*rejected_columns, "bronze_record_id", "rejection_reasons", "event_date")
        .unionByName(undecodable.select(
            *bronze.columns, "bronze_record_id",
            F.array(F.lit("DECODE_ERROR")).alias("rejection_reasons"),
            F.to_date("event_time").alias("event_date"),
        ))
    )

    inserted_valid = merge_insert_only(spark, valid, settings.SILVER_TRANSACTIONS, "transaction_id", "event_date")
    inserted_rejected = merge_insert_only(spark, rejected, settings.SILVER_REJECTED, "bronze_record_id", "ingestion_date")

    c = checked.agg(
        F.count(F.lit(1)).alias("decoded"),
        F.sum((F.col("occurrence") > 1).cast("int")).alias("duplicates"),
        F.sum(((F.col("occurrence") == 1) & (F.size("rejection_reasons") == 0)).cast("int")).alias("valid"),
        F.sum(((F.col("occurrence") == 1) & (F.size("rejection_reasons") > 0)).cast("int")).alias("rejected"),
        F.sum(((F.col("occurrence") == 1) & (F.size("rejection_reasons") == 0) & F.col("is_late_event")).cast("int")).alias("late"),
        F.sum((F.col("event_time") < F.col("ingestion_timestamp") - F.expr(f"INTERVAL {rules.late_threshold_minutes} MINUTES"))
              .cast("int")).alias("late_if_ingestion_reference"),
    ).collect()[0]
    undecodable_count = undecodable.count()
    marked_ok_in_bronze = undecodable.where(F.col("decode_status") == "OK").count()
    silver_rows = spark.read.format("delta").load(settings.SILVER_TRANSACTIONS).count()
    rejected_rows = spark.read.format("delta").load(settings.SILVER_REJECTED).count()
    by_reason = sorted((r["reason"], r["count"]) for r in spark.read.format("delta").load(settings.SILVER_REJECTED)
                       .select(F.explode("rejection_reasons").alias("reason")).groupBy("reason").count().collect())

    log("-------------------- silver summary --------------------")
    log(f"bronze rows               : {c['decoded'] + undecodable_count} (decoded {c['decoded']}, DECODE_ERROR {undecodable_count})")
    # Always shown (0 expected since the Bronze repair job): a non-zero value means
    # rows written by a decoder without the PERMISSIVE fix.
    log(f"  of which marked OK in Bronze but without transaction_id (every field null: "
        f"PERMISSIVE decode failure written before the decoder fix): {marked_ok_in_bronze}")
    log(f"duplicates removed        : {c['duplicates']}")
    log(f"valid                     : {c['valid']} (late events kept: {c['late']})")
    log(f"rejected                  : {c['rejected'] + undecodable_count} (rules {c['rejected']}, DECODE_ERROR {undecodable_count})")
    log(f"check                     : {c['valid']} + {c['rejected'] + undecodable_count} + {c['duplicates']} = "
        f"{c['valid'] + c['rejected'] + undecodable_count + c['duplicates']} (bronze {c['decoded'] + undecodable_count})")
    log(f"MERGE this run            : silver +{inserted_valid} rows, rejected +{inserted_rejected} rows")
    log(f"tables now                : silver.transactions {silver_rows} rows, silver.transactions_rejected {rejected_rows} rows")
    log(f"rejections by reason      : {', '.join(f'{k}={v}' for k, v in by_reason)}")
    log(f"[diagnostic] rows 'late' if ingestion_timestamp were the reference: {c['late_if_ingestion_reference']} "
        f"of {c['decoded']} (why kafka_timestamp is used)")
    print_detection_report(checked, undecodable)
    checked.unpersist()
    undecodable.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
