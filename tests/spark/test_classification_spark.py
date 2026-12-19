"""Shared Silver classification (payflow.common.classification), one Bronze row per
case, and the idempotence of the insert-only MERGE into the quarantine tables.

Run in the Spark container (.\\pf.ps1 spark-test). Delta comes from the image's
spark-defaults.conf (extensions + JARs); the tables are written in tmp_path, never
in MinIO. Every value is made up (masked PAN, fake token), never a real card.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from payflow.common.classification import (QUARANTINE_BUSINESS, QUARANTINE_LINEAGE, RUN_COLUMNS, SILVER_COLUMNS,
                                           RunInfo, classify, merge_insert_only)
from payflow.common.settings import load_silver_rules

T0 = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
BUSINESS = ("transaction_id", "event_time", "customer_id", "merchant_id", "mcc", "channel", "city", "country",
            "latitude", "longitude", "amount", "currency", "status", "is_fraud_injected", "fraud_type_injected",
            "anomaly_type_injected", "device_id", "pan_masked", "pan_token")
BRONZE_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("mcc", T.StringType()),
    T.StructField("channel", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("amount", T.StringType()),
    T.StructField("currency", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("is_fraud_injected", T.BooleanType()),
    T.StructField("fraud_type_injected", T.StringType()),
    T.StructField("anomaly_type_injected", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("pan_masked", T.StringType()),
    T.StructField("pan_token", T.StringType()),
    T.StructField("schema_id", T.IntegerType()),
    T.StructField("decode_status", T.StringType()),
    T.StructField("decode_error", T.StringType()),
    T.StructField("raw_value_sha256", T.StringType()),
    T.StructField("kafka_topic", T.StringType()),
    T.StructField("kafka_partition", T.IntegerType()),
    T.StructField("kafka_offset", T.LongType()),
    T.StructField("kafka_timestamp", T.TimestampType()),
    T.StructField("kafka_key", T.StringType()),
    T.StructField("ingestion_timestamp", T.TimestampType()),
    T.StructField("ingestion_date", T.DateType()),
])


def bronze_row(offset: int, **overrides) -> dict:
    """A valid decoded Bronze row at offset `offset` (kafka_timestamp = T0 + offset s)."""
    kafka_ts = T0 + timedelta(seconds=offset)
    row = {
        "transaction_id": f"tx-{offset}", "event_time": kafka_ts - timedelta(seconds=1),
        "customer_id": "C00001", "merchant_id": "M0001", "mcc": "5411", "channel": "POS",
        "city": "Casablanca", "country": "MA", "latitude": 33.57, "longitude": -7.59, "amount": "125.40",
        "currency": "MAD", "status": "APPROVED", "is_fraud_injected": False, "fraud_type_injected": None,
        "anomaly_type_injected": None, "device_id": None, "pan_masked": "411111******1111",
        "pan_token": "a1" * 32, "schema_id": 1, "decode_status": "OK", "decode_error": None,
        "raw_value_sha256": "b2" * 32, "kafka_topic": "transactions", "kafka_partition": 0,
        "kafka_offset": offset, "kafka_timestamp": kafka_ts, "kafka_key": "C00001",
        "ingestion_timestamp": kafka_ts + timedelta(seconds=30), "ingestion_date": kafka_ts.date(),
    }
    row.update(overrides)
    return row


def nulls(**overrides) -> dict:
    """Every business column null (what Bronze holds when the message is not decoded)."""
    return {**{name: None for name in BUSINESS}, **overrides}


# offset -> (overrides, expected outcome). Outcomes: VALID, DUPLICATE or the reasons.
CASES = {
    1: ({}, "VALID"),
    2: ({"amount": "0.00"}, ["AMOUNT_NOT_POSITIVE"]),
    3: ({"amount": "abc"}, ["AMOUNT_NOT_POSITIVE"]),            # not a number: null after try_cast
    4: ({"currency": "XYZ"}, ["CURRENCY_NOT_ALLOWED"]),
    5: ({"country": "ZZ"}, ["COUNTRY_NOT_ALLOWED"]),
    6: ({"channel": "FAX"}, ["CHANNEL_NOT_ALLOWED"]),
    7: ({"status": "PENDING"}, ["STATUS_NOT_ALLOWED"]),
    8: ({"merchant_id": None}, ["MERCHANT_MISSING"]),
    9: ({"merchant_id": "   "}, ["MERCHANT_MISSING"]),
    10: ({"event_time": T0 + timedelta(seconds=10, hours=2)}, ["EVENT_TIME_IN_FUTURE"]),
    11: ({"event_time": T0 + timedelta(seconds=11) - timedelta(hours=3)}, "VALID"),   # late but valid
    12: (nulls(decode_status="DECODE_ERROR", decode_error="AVRO_DECODE_FAILED"), ["DECODE_ERROR"]),
    13: (nulls(), ["DECODE_ERROR"]),                             # struct of nulls marked OK (PERMISSIVE)
    14: ({"transaction_id": "tx-1"}, "DUPLICATE"),               # re-send of offset 1
    15: ({"currency": "XYZ", "country": "ZZ"}, ["CURRENCY_NOT_ALLOWED", "COUNTRY_NOT_ALLOWED"]),
    16: ({"transaction_id": "tx-16", "amount": "0.00"}, ["AMOUNT_NOT_POSITIVE"]),
    17: ({"transaction_id": "tx-16"}, "VALID"),                  # corrected re-send of a rejected event
}
RUN = RunInfo(run_id="test-run", bronze_version=7)


def key(offset: int) -> str:
    return f"transactions-0-{offset}"


@pytest.fixture(scope="module")
def result(spark):
    rows = [Row(**bronze_row(offset, **overrides)) for offset, (overrides, _) in CASES.items()]
    bronze = spark.createDataFrame(rows, BRONZE_SCHEMA)
    return classify(bronze, load_silver_rules(), RUN)


@pytest.fixture(scope="module")
def outcomes(result):
    valid = {r["bronze_record_id"] for r in result.valid.collect()}
    duplicates = {r["bronze_record_id"]: r.asDict() for r in result.duplicates.collect()}
    rejected = {r["bronze_record_id"]: r.asDict() for r in result.rejected.collect()}
    return valid, duplicates, rejected


def test_every_row_has_exactly_one_outcome(outcomes):
    valid, duplicates, rejected = outcomes
    assert not (valid & set(duplicates)) and not (valid & set(rejected)) and not (set(duplicates) & set(rejected))
    assert valid | set(duplicates) | set(rejected) == {key(o) for o in CASES}


@pytest.mark.parametrize("offset", sorted(CASES))
def test_outcome_of_each_case(outcomes, offset):
    valid, duplicates, rejected = outcomes
    expected = CASES[offset][1]
    if expected == "VALID":
        assert key(offset) in valid
    elif expected == "DUPLICATE":
        assert key(offset) in duplicates
    else:
        assert rejected[key(offset)]["rejection_reasons"] == expected


def test_duplicate_points_to_the_valid_row(outcomes):
    _, duplicates, _ = outcomes
    row = duplicates[key(14)]
    assert (row["duplicate_of"], row["reason"], row["rejection_stage"]) == (key(1), "DUPLICATE", "SILVER_DEDUP")


def test_late_event_is_flagged(result):
    late = {r["bronze_record_id"]: r["is_late_event"] for r in result.valid.collect()}
    assert late[key(11)] is True and late[key(1)] is False


def test_decode_status_is_copied_from_bronze(outcomes):
    _, _, rejected = outcomes
    # 12: decode error in Bronze. 13: the struct of nulls Bronze marked OK (fixed in
    # Bronze v7 by the step 3 UPDATE): the quarantine copies Bronze, it does not
    # recompute, so GX (decode_consistent) would flag such a row.
    assert (rejected[key(12)]["decode_status"], rejected[key(12)]["decode_error"]) == ("DECODE_ERROR",
                                                                                       "AVRO_DECODE_FAILED")
    assert rejected[key(13)]["decode_status"] == "OK"
    assert rejected[key(13)]["rejection_reasons"] == ["DECODE_ERROR"]


def test_quarantine_rows_carry_the_run_metadata(outcomes):
    _, duplicates, rejected = outcomes
    for row in [*rejected.values(), *duplicates.values()]:
        assert (row["run_id"], row["bronze_version"]) == ("test-run", 7)
        assert row["quarantined_at"] is not None
    assert {r["rejection_stage"] for r in rejected.values()} == {"SILVER_RULES"}


def test_amount_raw_keeps_the_received_value(outcomes):
    _, _, rejected = outcomes
    assert (rejected[key(3)]["amount_raw"], rejected[key(3)]["amount"]) == ("abc", None)


def test_output_columns(result):
    assert tuple(result.valid.columns) == SILVER_COLUMNS
    assert tuple(result.rejected.columns) == (*QUARANTINE_LINEAGE, *QUARANTINE_BUSINESS, "rejection_reasons",
                                              "rejection_stage", *RUN_COLUMNS)
    assert tuple(result.duplicates.columns) == (*QUARANTINE_LINEAGE, *QUARANTINE_BUSINESS, "duplicate_of",
                                                "reason", "rejection_stage", *RUN_COLUMNS)
    forbidden = {"card_pan", "pan", "value", "payload"}
    for frame in (result.valid, result.rejected, result.duplicates):
        assert not forbidden & {c.lower() for c in frame.columns}


def test_merge_into_quarantine_is_idempotent(spark, result, tmp_path):
    rejected_path = str(tmp_path / "quarantine_rejected")
    duplicates_path = str(tmp_path / "quarantine_duplicates")
    silver_path = str(tmp_path / "silver")
    assert merge_insert_only(spark, result.rejected, rejected_path, "bronze_record_id") == 13
    assert merge_insert_only(spark, result.duplicates, duplicates_path, "bronze_record_id") == 1
    assert merge_insert_only(spark, result.valid, silver_path, "transaction_id", partition_by="event_date") == 3

    # Second run (new run id, same Bronze): nothing inserted, nothing rewritten.
    bronze = spark.createDataFrame([Row(**bronze_row(o, **ov)) for o, (ov, _) in CASES.items()], BRONZE_SCHEMA)
    again = classify(bronze, load_silver_rules(), RunInfo(run_id="second-run", bronze_version=8))
    assert merge_insert_only(spark, again.rejected, rejected_path, "bronze_record_id") == 0
    assert merge_insert_only(spark, again.duplicates, duplicates_path, "bronze_record_id") == 0
    assert merge_insert_only(spark, again.valid, silver_path, "transaction_id", partition_by="event_date") == 0

    stored = spark.read.format("delta").load(rejected_path)
    assert stored.count() == 13
    assert {r["run_id"] for r in stored.select("run_id").distinct().collect()} == {"test-run"}
    assert spark.read.format("delta").load(duplicates_path).count() == 1
