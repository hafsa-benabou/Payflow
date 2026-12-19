"""Computed columns given to Great Expectations."""

from __future__ import annotations

import pandas as pd
from quality_builders import prepared_silver, silver_rows

from payflow.quality import frames


def test_bronze_record_ids_match_spark_concat_ws():
    bronze = pd.DataFrame({"kafka_topic": ["transactions"], "kafka_partition": [0], "kafka_offset": [67093]})
    assert list(frames.bronze_record_ids(bronze)) == ["transactions-0-67093"]


def test_prepare_silver_columns():
    prepared = prepared_silver(silver_rows(2))
    assert list(prepared["future_delta_s"]) == [-2.0, -2.0]
    assert list(prepared["amount_num"]) == [125.4, 125.4]
    assert list(prepared["key_topic"]) == ["transactions", "transactions"]
    assert list(prepared["key_offset"]) == ["1", "2"]
    assert list(prepared["decode_status"]) == ["OK", "OK"]


def test_bronze_key_split_keeps_a_dashed_topic():
    frame = silver_rows(1)
    frame.loc[0, "bronze_record_id"] = "my-topic-3-42"
    prepared = prepared_silver(frame)
    assert (prepared.loc[0, "key_topic"], prepared.loc[0, "key_partition"], prepared.loc[0, "key_offset"]) == (
        "my-topic", "3", "42")


def test_decode_consistency_truth_table():
    rejected = pd.DataFrame({
        "bronze_record_id": ["a", "b", "c", "d"],
        "decode_status": ["DECODE_ERROR", "OK", "DECODE_ERROR", "OK"],
        "rejection_reasons": [["DECODE_ERROR"], ["AMOUNT_NOT_POSITIVE"], ["AMOUNT_NOT_POSITIVE"], ["DECODE_ERROR"]],
    })
    prepared = frames.prepare_rejected(rejected)
    assert list(prepared["decode_consistent"]) == [True, True, False, False]
    assert list(prepared["reasons_len"]) == [1, 1, 1, 1]


def test_explode_reasons_one_row_per_reason():
    rejected = pd.DataFrame({"bronze_record_id": ["a", "b"],
                             "rejection_reasons": [["CURRENCY_NOT_ALLOWED", "COUNTRY_NOT_ALLOWED"], []]})
    exploded = frames.explode_reasons(rejected)
    assert list(zip(exploded["bronze_record_id"], exploded["reason"])) == [
        ("a", "CURRENCY_NOT_ALLOWED"), ("a", "COUNTRY_NOT_ALLOWED")]
