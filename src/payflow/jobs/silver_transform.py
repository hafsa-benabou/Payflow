"""Silver: Bronze -> s3a://silver/transactions (valid) + the two quarantine tables.

Batch job, safe to re-run (every output is an insert-only MERGE on a stable key).

1. Bronze is read at an explicit version (bronze_version of every quarantined row).
2. The rows are classified by payflow.common.classification (the code shared with
   quarantine_backfill): VALID, REJECTED or DUPLICATE, exactly one outcome per row.
       AMOUNT_NOT_POSITIVE    amount null, not a number, or <= amount.min_exclusive
       CURRENCY_NOT_ALLOWED   currency not in the closed list
       COUNTRY_NOT_ALLOWED    country not in the closed list (ISO-2)
       CHANNEL_NOT_ALLOWED    channel not in the closed list
       STATUS_NOT_ALLOWED     status not in the closed list
       MERCHANT_MISSING       merchant_id null or blank
       EVENT_TIME_IN_FUTURE   event_time > kafka_timestamp + future tolerance
       DECODE_ERROR           the Kafka message could not be decoded (Bronze), or a
                              Bronze row without its required transaction_id
   Thresholds, lists and codes: config/silver_rules.yaml. Late events are NOT
   rejected (is_late_event). Deduplication by transaction_id among the clean rows.
3. MERGE INTO silver/transactions on transaction_id, quarantine/transactions_rejected
   and quarantine/transactions_duplicates on bronze_record_id (insert-only).
   silver/transactions_rejected (step 3) is no longer written; it is kept as it is.
4. Report: counts, then "detector x injected label" with false positives/negatives.
"""

from __future__ import annotations

from payflow.common import settings
from payflow.common.classification import (
    DECODE_ERROR, DUPLICATE_REASON, check_rejection_codes, classify, merge_insert_only, new_run,
    read_bronze_snapshot,
)
from payflow.common.settings import load_silver_rules
from payflow.common.spark_session import create_spark, log

DETECTORS = (
    "AMOUNT_NOT_POSITIVE", "CURRENCY_NOT_ALLOWED", "COUNTRY_NOT_ALLOWED", "CHANNEL_NOT_ALLOWED",
    "STATUS_NOT_ALLOWED", "MERCHANT_MISSING", "EVENT_TIME_IN_FUTURE", DECODE_ERROR, DUPLICATE_REASON, "LATE",
)
# Which detector should catch which injected label (measurement only).
EXPECTED_DETECTOR = {
    "NON_POSITIVE_AMOUNT": "AMOUNT_NOT_POSITIVE",
    "INVALID_CURRENCY": "CURRENCY_NOT_ALLOWED",
    "INVALID_COUNTRY": "COUNTRY_NOT_ALLOWED",
    "MISSING_MERCHANT": "MERCHANT_MISSING",
    "FUTURE_TIMESTAMP": "EVENT_TIME_IN_FUTURE",
    "DUPLICATE": DUPLICATE_REASON,
    "LATE_EVENT": "LATE",
    "(poison)": DECODE_ERROR,
}


def labelled_outcomes(result):
    """(label, detected) for every Bronze row: the label is what the generator
    injected, 'detected' what the data-only classification found."""
    from pyspark.sql import functions as F

    late = F.when(F.col("is_late_event"), F.array(F.lit("LATE"))).otherwise(F.array())
    label = F.coalesce(F.col("anomaly_type_injected"), F.lit("NONE"))
    undecodable_label = F.when(F.col("kafka_key") == "poison", F.lit("(poison)")).otherwise(F.lit("(undecodable)"))
    is_decode_error = F.array_contains("rejection_reasons", DECODE_ERROR)
    valid = result.valid.select(label.alias("label"), late.alias("detected"))
    duplicates = result.duplicates.select(label.alias("label"), F.concat(F.array(F.lit(DUPLICATE_REASON)), late).alias("detected"))
    rejected = result.rejected.select(
        F.when(is_decode_error, undecodable_label).otherwise(label).alias("label"),
        F.when(is_decode_error, F.col("rejection_reasons")).otherwise(F.concat("rejection_reasons", late)).alias("detected"),
    )
    return valid.unionByName(duplicates).unionByName(rejected)


def print_detection_report(rows) -> None:
    """'detector x injected label' table + TP / FN / FP per injected type."""
    from pyspark.sql import functions as F

    totals = {r["label"]: r["count"] for r in rows.groupBy("label").count().collect()}
    cells = {(r["label"], r["detector"]): r["count"]
             for r in rows.select("label", F.explode("detected").alias("detector"))
             .groupBy("label", "detector").count().collect()}

    short = {"AMOUNT_NOT_POSITIVE": "AMOUNT", "CURRENCY_NOT_ALLOWED": "CURR", "COUNTRY_NOT_ALLOWED": "CTRY",
             "CHANNEL_NOT_ALLOWED": "CHAN", "STATUS_NOT_ALLOWED": "STAT", "MERCHANT_MISSING": "MERCH",
             "EVENT_TIME_IN_FUTURE": "FUTURE", DECODE_ERROR: "DECODE", DUPLICATE_REASON: "DUP", "LATE": "LATE"}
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
    for detector in [d for d in DETECTORS if d not in EXPECTED_DETECTOR.values()]:
        fired = sum(count for (_, d), count in cells.items() if d == detector)
        log(f"  {'(no injected type)':<20} {detector:<22} {'-':>8} {'-':>6} {'-':>6} {fired:>6}")


def main() -> None:
    spark, _ = create_spark("payflow-silver-transform")
    from pyspark.sql import functions as F

    rules = load_silver_rules()
    check_rejection_codes(rules)
    log(f"silver: rules from {settings.SILVER_RULES_FILE}: future > kafka_timestamp + {rules.future_tolerance_minutes} min, "
        f"late < kafka_timestamp - {rules.late_threshold_minutes} min, amount > {rules.amount_min_exclusive}")
    bronze_version, bronze = read_bronze_snapshot(spark, settings.BRONZE_TRANSACTIONS)
    run = new_run("silver", bronze_version)
    log(f"silver: bronze version {bronze_version}, run_id {run.run_id}")
    result = classify(bronze, rules, run)

    inserted_valid = merge_insert_only(spark, result.valid, settings.SILVER_TRANSACTIONS, "transaction_id", "event_date")
    inserted_rejected = merge_insert_only(spark, result.rejected, settings.QUARANTINE_REJECTED, "bronze_record_id")
    inserted_duplicates = merge_insert_only(spark, result.duplicates, settings.QUARANTINE_DUPLICATES, "bronze_record_id")

    typed = result.typed
    c = typed.agg(
        F.count(F.lit(1)).alias("bronze"),
        F.sum(F.col("decoded_ok").cast("int")).alias("decoded"),
        F.sum(((F.col("decode_status") == "OK") & ~F.col("decoded_ok")).cast("int")).alias("ok_without_id"),
        F.sum((F.col("decoded_ok") & (F.col("event_time") < F.col("ingestion_timestamp")
                                      - F.expr(f"INTERVAL {rules.late_threshold_minutes} MINUTES"))).cast("int"))
        .alias("late_if_ingestion_reference"),
    ).collect()[0]
    valid_count = result.valid.count()
    late_valid = result.valid.where("is_late_event").count()
    duplicate_count = result.duplicates.count()
    rejected_count = result.rejected.count()
    decode_errors = result.rejected.where(F.array_contains("rejection_reasons", DECODE_ERROR)).count()
    silver_rows = spark.read.format("delta").load(settings.SILVER_TRANSACTIONS).count()
    quarantine = spark.read.format("delta").load(settings.QUARANTINE_REJECTED)
    quarantine_rows = quarantine.count()
    duplicate_rows = spark.read.format("delta").load(settings.QUARANTINE_DUPLICATES).count()
    by_reason = sorted((r["reason"], r["count"]) for r in quarantine.select(F.explode("rejection_reasons").alias("reason"))
                       .groupBy("reason").count().collect())

    log("-------------------- silver summary --------------------")
    log(f"bronze rows               : {c['bronze']} (decoded {c['decoded']}, DECODE_ERROR {c['bronze'] - c['decoded']})")
    # Always shown (0 expected since the Bronze repair job): a non-zero value means
    # rows written by a decoder without the PERMISSIVE fix.
    log(f"  of which marked OK in Bronze but without transaction_id (every field null: "
        f"PERMISSIVE decode failure written before the decoder fix): {c['ok_without_id']}")
    log(f"duplicates                : {duplicate_count} (later copies of a valid transaction -> quarantine)")
    log(f"valid                     : {valid_count} (late events kept: {late_valid})")
    log(f"rejected                  : {rejected_count} (rules {rejected_count - decode_errors}, DECODE_ERROR {decode_errors})")
    log(f"check                     : {valid_count} + {rejected_count} + {duplicate_count} = "
        f"{valid_count + rejected_count + duplicate_count} (bronze {c['bronze']})")
    log(f"MERGE this run            : silver +{inserted_valid}, quarantine.transactions_rejected +{inserted_rejected}, "
        f"quarantine.transactions_duplicates +{inserted_duplicates}")
    log(f"tables now                : silver.transactions {silver_rows}, quarantine.transactions_rejected {quarantine_rows}, "
        f"quarantine.transactions_duplicates {duplicate_rows}")
    log(f"rejections by reason      : {', '.join(f'{k}={v}' for k, v in by_reason)}")
    log(f"[diagnostic] rows 'late' if ingestion_timestamp were the reference: {c['late_if_ingestion_reference']} "
        f"of {c['decoded']} (why kafka_timestamp is used)")
    print_detection_report(labelled_outcomes(result))
    typed.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
