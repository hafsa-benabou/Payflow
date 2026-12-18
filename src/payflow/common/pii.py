"""Card number (PAN) protection: masking, salted token, Luhn, Confluent header.

Each rule exists twice:
- a pure Python function: the reference, unit-tested on the host (tests/test_pii.py);
- an equivalent Spark expression used by the jobs, checked against the Python
  reference on the same cases (tests/spark/test_pii_spark.py).

Only "[0-9]" counts as a digit on both sides (ASCII digits, same as Java regex),
so that Python and Spark always agree.
"""

from __future__ import annotations

import hashlib
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pyspark is only available inside the Spark image
    from pyspark.sql import Column

PAN_MIN_DIGITS = 13
PAN_MAX_DIGITS = 19
KEEP_FIRST = 6  # BIN (issuer identification number), allowed in clear by PCI DSS
KEEP_LAST = 4
MASK_CHAR = "*"

CONFLUENT_MAGIC_BYTE = 0
CONFLUENT_HEADER_SIZE = 5  # 1 magic byte + 4-byte big-endian schema id

_NON_DIGIT = re.compile(r"[^0-9]")


# ---------------------------------------------------------------------------
# Pure Python reference
# ---------------------------------------------------------------------------
def digits_only(value: str | None) -> str | None:
    """Keep the ASCII digits only ("4000 6873-6416" -> "400068736416")."""
    return None if value is None else _NON_DIGIT.sub("", value)


def mask_pan(value: str | None) -> str | None:
    """6 first + '*' + 4 last digits, length preserved, if 13 to 19 digits;
    otherwise every digit is masked (a malformed number reveals nothing)."""
    digits = digits_only(value)
    if digits is None:
        return None
    if PAN_MIN_DIGITS <= len(digits) <= PAN_MAX_DIGITS:
        hidden = len(digits) - KEEP_FIRST - KEEP_LAST
        return digits[:KEEP_FIRST] + MASK_CHAR * hidden + digits[-KEEP_LAST:]
    return MASK_CHAR * len(digits)


def pan_token(value: str | None, salt: str) -> str | None:
    """SHA-256(salt + digits) in lower-case hex: same card -> same token, and the
    number cannot be recovered without the salt."""
    digits = digits_only(value)
    if digits is None:
        return None
    return hashlib.sha256((salt + digits).encode("utf-8")).hexdigest()


def luhn_valid(number: str | None) -> bool:
    """Luhn checksum of a digit string (False for anything that is not digits only)."""
    if not number or not number.isascii() or not number.isdigit():
        return False
    total = 0
    for position, char in enumerate(reversed(number)):
        digit = int(char)
        if position % 2 == 1:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return total % 10 == 0


def parse_confluent_header(data: bytes | None) -> tuple[int, int, bytes]:
    """Split a Confluent-framed message into (magic byte, schema id, Avro payload).

    Raises ValueError if the message is shorter than the 5-byte header. The magic
    byte is returned as is: the caller decides what a value other than 0 means.
    """
    if data is None or len(data) < CONFLUENT_HEADER_SIZE:
        size = "None" if data is None else f"{len(data)} bytes"
        raise ValueError(f"message too short for a Confluent header ({size}, need {CONFLUENT_HEADER_SIZE})")
    return data[0], int.from_bytes(data[1:5], "big"), bytes(data[5:])


# ---------------------------------------------------------------------------
# Spark expressions (same rules, evaluated by the JVM: no Python UDF)
# ---------------------------------------------------------------------------
def _f():
    from pyspark.sql import functions as F

    return F


def digits_col(value: Column) -> Column:
    return _f().regexp_replace(value, "[^0-9]", "")


def mask_pan_col(value: Column) -> Column:
    """Spark version of mask_pan()."""
    F = _f()
    digits = digits_col(value)
    n = F.length(digits)
    head = digits.substr(F.lit(1), F.lit(KEEP_FIRST))
    middle = F.regexp_replace(digits.substr(F.lit(KEEP_FIRST + 1), n - F.lit(KEEP_FIRST + KEEP_LAST)), "[0-9]", MASK_CHAR)
    tail = digits.substr(n - F.lit(KEEP_LAST - 1), F.lit(KEEP_LAST))
    return (
        F.when(value.isNull(), F.lit(None).cast("string"))
        .when((n >= PAN_MIN_DIGITS) & (n <= PAN_MAX_DIGITS), F.concat(head, middle, tail))
        .otherwise(F.regexp_replace(digits, "[0-9]", MASK_CHAR))
    )


def pan_token_col(value: Column, salt: str) -> Column:
    """Spark version of pan_token(): sha2(concat(salt, digits), 256).

    Known limit: the salt becomes a literal of the Spark plan. The Spark UI and
    the event log are disabled for that reason, and the jobs never call explain().
    """
    F = _f()
    return F.sha2(F.concat(F.lit(salt), digits_col(value)), 256)


def luhn_valid_sql(digits_expr: str) -> str:
    """SQL boolean expression: Luhn checksum of a string made of digits only.

    Position k = 0 is the rightmost digit; odd positions are doubled (minus 9 if > 9).
    Only meant for strings already filtered to 13-19 digits.
    """
    d = digits_expr
    digit = f"CAST(substring({d}, length({d}) - k, 1) AS INT)"
    return (
        f"(aggregate(transform(sequence(0, length({d}) - 1), k -> "
        f"CASE WHEN k % 2 = 1 THEN CASE WHEN {digit} * 2 > 9 THEN {digit} * 2 - 9 ELSE {digit} * 2 END "
        f"ELSE {digit} END), 0, (acc, x) -> acc + x) % 10 = 0)"
    )


def confluent_magic_col(value: Column) -> Column:
    """Magic byte as 2 hex characters ('00' for a Confluent-framed message)."""
    F = _f()
    return F.hex(F.substring(value, 1, 1))


def confluent_schema_id_col(value: Column) -> Column:
    """Bytes 2 to 5, big-endian, as an int (null if out of the int range)."""
    F = _f()
    return F.conv(F.hex(F.substring(value, 2, 4)), 16, 10).cast("int")


def confluent_payload_col(value: Column) -> Column:
    """Avro body: everything after the 5-byte header."""
    F = _f()
    return value.substr(F.lit(CONFLUENT_HEADER_SIZE + 1), F.length(value) - F.lit(CONFLUENT_HEADER_SIZE))
