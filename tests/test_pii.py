"""Host tests of the PAN protection rules (pure Python reference of src/payflow/common/pii.py).

The Spark expressions are checked against these same functions in
tests/spark/test_pii_spark.py (inside the Spark container).
"""

import hashlib
import re

import pytest

from payflow.common.pii import (
    luhn_valid,
    mask_pan,
    pan_token,
    parse_confluent_header,
)

# Dummy salt for the tests only (the real one lives in .env and is never in the code).
TEST_SALT = "payflow-test-salt-0123456789abcdef"
OTHER_SALT = "payflow-test-salt-fedcba9876543210"
# Public test card numbers (payment network documentation), never real cards.
VISA_16 = "4111111111111111"
PAN_19 = "4000123412341234123"


# ---------------------------------------------------------------------------
# mask_pan
# ---------------------------------------------------------------------------
def test_mask_16_digits_keeps_bin_and_last_4():
    assert mask_pan(VISA_16) == "411111******1111"


def test_mask_19_digits_keeps_length():
    masked = mask_pan(PAN_19)
    assert masked == "400012" + "*" * 9 + "4123"
    assert len(masked) == 19


def test_mask_13_digits_lower_bound():
    assert mask_pan("4222222222222") == "422222***2222"


@pytest.mark.parametrize("formatted", ["4111 1111 1111 1111", "4111-1111-1111-1111", " 4111-1111 1111-1111 "])
def test_mask_ignores_spaces_and_dashes(formatted):
    assert mask_pan(formatted) == "411111******1111"


@pytest.mark.parametrize("value", ["123456789012", "4111", "41111111111111111111"])  # 12, 4 and 20 digits
def test_mask_out_of_range_hides_every_digit(value):
    masked = mask_pan(value)
    assert masked == "*" * len(value)
    assert not re.search(r"[0-9]", masked)


def test_mask_empty_and_none():
    assert mask_pan("") == ""
    assert mask_pan(None) is None


def test_mask_never_reveals_more_than_10_digits():
    for length in range(13, 20):
        pan = "9" * length
        assert len(re.findall(r"[0-9]", mask_pan(pan))) == 10


# ---------------------------------------------------------------------------
# pan_token
# ---------------------------------------------------------------------------
def test_token_known_vector():
    # sha256("payflow-test-salt-0123456789abcdef" + "4111111111111111"): fixes the
    # formula (salt first, then the digits, lower-case hex) against any silent change.
    assert pan_token(VISA_16, TEST_SALT) == "96b766a745123325258f6542ce00a610eb219025fcc5f181c5dc1a8a76509ac5"


def test_token_is_deterministic_and_ignores_formatting():
    assert pan_token(VISA_16, TEST_SALT) == pan_token(VISA_16, TEST_SALT)
    assert pan_token("4111 1111-1111 1111", TEST_SALT) == pan_token(VISA_16, TEST_SALT)


def test_token_depends_on_salt():
    assert pan_token(VISA_16, TEST_SALT) != pan_token(VISA_16, OTHER_SALT)


def test_token_differs_between_cards():
    assert pan_token(VISA_16, TEST_SALT) != pan_token("4111111111111129", TEST_SALT)


def test_token_is_hex_sha256_and_hides_the_pan():
    token = pan_token(VISA_16, TEST_SALT)
    assert re.fullmatch(r"[0-9a-f]{64}", token)
    assert VISA_16 not in token
    # Without the salt, the plain SHA-256 of the PAN is not the token.
    assert token != hashlib.sha256(VISA_16.encode()).hexdigest()


def test_token_none():
    assert pan_token(None, TEST_SALT) is None


# ---------------------------------------------------------------------------
# luhn_valid
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("number", [VISA_16, "79927398713", "5555555555554444", "4000056655665556"])
def test_luhn_valid_numbers(number):
    assert luhn_valid(number)


@pytest.mark.parametrize("number", ["4111111111111112", "79927398710", "1234567812345678"])
def test_luhn_invalid_checksum(number):
    assert not luhn_valid(number)


@pytest.mark.parametrize("value", [None, "", "4111 1111 1111 1111", "4111-1111", "41a1", "\u0664\u0661"])
def test_luhn_rejects_non_digit_strings(value):
    # "\u0664\u0661" = Arabic-Indic digits: not ASCII, so not a card number here.
    assert not luhn_valid(value)


# ---------------------------------------------------------------------------
# parse_confluent_header
# ---------------------------------------------------------------------------
def test_header_schema_id_1():
    assert parse_confluent_header(b"\x00\x00\x00\x00\x01" + b"avro") == (0, 1, b"avro")


def test_header_schema_id_2():
    assert parse_confluent_header(b"\x00\x00\x00\x00\x02" + b"\x02\x10") == (0, 2, b"\x02\x10")


def test_header_schema_id_is_big_endian():
    assert parse_confluent_header(b"\x00\x00\x00\x01\x00")[1] == 256
    assert parse_confluent_header(b"\x00\x7f\xff\xff\xff")[1] == 2**31 - 1


def test_header_exactly_5_bytes_gives_empty_payload():
    assert parse_confluent_header(b"\x00\x00\x00\x00\x01") == (0, 1, b"")


def test_header_returns_a_wrong_magic_as_is():
    # A JSON message starts with "{" (0x7B): the caller flags it as BAD_MAGIC_BYTE.
    magic, _, _ = parse_confluent_header(b'{"amount": 1}')
    assert magic == 0x7B


@pytest.mark.parametrize("data", [None, b"", b"\x00", b"\x00\x00\x00\x01"])
def test_header_too_short(data):
    with pytest.raises(ValueError, match="too short"):
        parse_confluent_header(data)
