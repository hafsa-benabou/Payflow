"""Parity of the Spark expressions with the Python reference (src/payflow/common/pii.py).

Run in the Spark container (.\\pf.ps1 spark-test). The jobs only use the Spark
versions; the Python versions are the reference tested on the host (tests/test_pii.py).
Every value below is a public test number or a made-up string, never a real card.
"""

import pytest
from pyspark.sql import functions as F

from payflow.common.pii import (
    confluent_magic_col,
    confluent_payload_col,
    confluent_schema_id_col,
    digits_col,
    digits_only,
    luhn_valid,
    luhn_valid_sql,
    mask_pan,
    mask_pan_col,
    pan_token,
    pan_token_col,
    parse_confluent_header,
)

TEST_SALT = "payflow-test-salt-0123456789abcdef"

# 20 cases: well-formed PANs, separators, bounds, too short / too long, empty, null,
# text around a number, non-ASCII digits (ignored on both sides).
CASES = [
    "4111111111111111",
    "4111 1111 1111 1111",
    "4111-1111-1111-1111",
    "4000123412341234123",  # 19 digits
    "4222222222222",  # 13 digits
    "123456789012",  # 12 digits: too short
    "41111111111111111111",  # 20 digits: too long
    "",
    None,
    "abc",
    "5555555555554444",
    "4000056655665556",
    "4111111111111112",  # bad Luhn checksum
    "  5100 0000 0000 0008  ",
    "4111111111111111 ",
    "+212 600-000-000",
    "\u0664\u0661 4111 1111 1111 1111",  # Arabic-Indic digits are not [0-9]
    "0000000000000000",
    "9999999999999999999",
    "card 4111111111111111 exp 12/30",  # 20 digits once joined: fully masked
]


@pytest.fixture(scope="module")
def results(spark):
    frame = spark.createDataFrame(list(enumerate(CASES)), "i int, value string")
    rows = (
        frame.select(
            "i",
            mask_pan_col(F.col("value")).alias("masked"),
            pan_token_col(F.col("value"), TEST_SALT).alias("token"),
            digits_col(F.col("value")).alias("digits"),
        )
        .orderBy("i")
        .collect()
    )
    return {row.i: row for row in rows}


def test_twenty_cases():
    assert len(CASES) == 20


@pytest.mark.parametrize("index", range(len(CASES)))
def test_mask_parity(results, index):
    assert results[index].masked == mask_pan(CASES[index])


@pytest.mark.parametrize("index", range(len(CASES)))
def test_token_parity(results, index):
    assert results[index].token == pan_token(CASES[index], TEST_SALT)


@pytest.mark.parametrize("index", range(len(CASES)))
def test_digits_parity(results, index):
    assert results[index].digits == digits_only(CASES[index])


def test_luhn_parity(spark):
    numbers = sorted({digits_only(c) for c in CASES if digits_only(c)})
    frame = spark.createDataFrame([(n,) for n in numbers], "d string")
    rows = frame.select("d", F.expr(luhn_valid_sql("d")).alias("ok")).collect()
    assert len(rows) == len(numbers)
    for row in rows:
        assert row.ok == luhn_valid(row.d), row.d


HEADERS = [
    b"\x00\x00\x00\x00\x01avro-v1",
    b"\x00\x00\x00\x00\x02\x02\x10",
    b"\x00\x00\x00\x01\x00",
    b"\x00\x7f\xff\xff\xffx",
    b'{"amount": 1}',
    b"\x00\x00\x00\x00\x02",
]


def test_confluent_header_parity(spark):
    frame = spark.createDataFrame([(i, bytearray(h)) for i, h in enumerate(HEADERS)], "i int, value binary")
    rows = (
        frame.select(
            "i",
            confluent_magic_col(F.col("value")).alias("magic"),
            confluent_schema_id_col(F.col("value")).alias("schema_id"),
            confluent_payload_col(F.col("value")).alias("payload"),
        )
        .orderBy("i")
        .collect()
    )
    for row in rows:
        magic, schema_id, payload = parse_confluent_header(HEADERS[row.i])
        assert row.magic == f"{magic:02X}"
        assert row.schema_id == schema_id
        assert bytes(row.payload) == payload


def test_schema_id_out_of_int_range_is_null(spark):
    # Python reads 0xFFFFFFFF as 4294967295; Spark gives null, which the Bronze job
    # reports as UNKNOWN_SCHEMA_ID (a registry id is always a positive int).
    value = b"\x00\xff\xff\xff\xffbody"
    assert parse_confluent_header(value)[1] == 2**32 - 1
    row = spark.createDataFrame([(bytearray(value),)], "value binary").select(
        confluent_schema_id_col(F.col("value")).alias("schema_id")
    ).first()
    assert row.schema_id is None
