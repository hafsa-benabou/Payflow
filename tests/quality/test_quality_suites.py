"""Great Expectations suites: each one passes on valid rows, and ONE faulty row
fails exactly the expectation of its rule (no more, no less)."""

from __future__ import annotations

import json
from datetime import timedelta
from decimal import Decimal

import pandas as pd
import pytest
from quality_builders import (CONTROL_PAN, DUPLICATE_TEXT, REJECTED_TEXT, SILVER_TEXT, bronze_status_of,
                              duplicate_dicts, prepared_silver, rejected_dicts, silver_rows)

from payflow.quality import frames, suites


def failed(run: suites.SuiteRun) -> set[str]:
    return {r.name for r in run.results if not r.success}


def run_silver(frame, params, status="OK", bronze=None):
    return suites.run_suite(suites.silver_suite(prepared_silver(frame, status, bronze), params, SILVER_TEXT))


def run_rejected(rows, params):
    prepared = frames.prepare_rejected(pd.DataFrame(rows))
    return suites.run_suite(suites.rejected_suite(prepared, frames.explode_reasons(prepared), params, REJECTED_TEXT))


def run_duplicates(rows):
    return suites.run_suite(suites.duplicates_suite(frames.prepare_duplicates(pd.DataFrame(rows)), DUPLICATE_TEXT))


# ---------------------------------------------------------------- valid data
def test_silver_suite_passes_on_valid_rows(params):
    run = run_silver(silver_rows(), params)
    assert failed(run) == set()
    names = {r.name for r in run.results}
    assert {"silver.amount_range", "silver.unique[bronze_key]", "silver.no_clear_pan[city]",
            "silver.row_count"} <= names


def test_rejected_suite_passes_on_valid_rows(params):
    assert failed(run_rejected(rejected_dicts(), params)) == set()


def test_duplicates_suite_passes_on_valid_rows():
    assert failed(run_duplicates(duplicate_dicts())) == set()


# ---------------------------------------------------------------- one faulty Silver row
def _set(column, value):
    def mutate(frame):
        frame.loc[1, column] = value
        return frame
    return mutate


def _future(frame):
    frame.loc[1, "event_time"] = frame.loc[1, "kafka_timestamp"] + timedelta(hours=2)
    return frame


def _duplicate_id(frame):
    frame.loc[2, "transaction_id"] = frame.loc[1, "transaction_id"]
    return frame


# (label, mutation of ONE row, the only expectation expected to fail, failing rows)
SILVER_FAULTS = [
    ("amount_zero", _set("amount", Decimal("0.00")), "silver.amount_range", 1),
    ("amount_negative", _set("amount", Decimal("-12.50")), "silver.amount_range", 1),
    ("amount_above_max", _set("amount", Decimal("5000000.00")), "silver.amount_range", 1),
    ("currency", _set("currency", "XYZ"), "silver.in_set[currency]", 1),
    ("country", _set("country", "ZZ"), "silver.in_set[country]", 1),
    ("merchant_null", _set("merchant_id", None), "silver.not_null[merchant_id]", 1),
    ("merchant_blank", _set("merchant_id", "   "), "silver.merchant_not_blank", 1),
    ("future_timestamp", _future, "silver.future_delta_s", 1),
    ("clear_pan", _set("city", CONTROL_PAN), "silver.no_clear_pan[city]", 1),
    # both rows sharing the id are reported by GX
    ("duplicate_transaction_id", _duplicate_id, "silver.unique[transaction_id]", 2),
]


@pytest.mark.parametrize("label, mutate, expected, rows", SILVER_FAULTS, ids=[f[0] for f in SILVER_FAULTS])
def test_silver_fault_fails_exactly_its_expectation(params, label, mutate, expected, rows):
    run = run_silver(mutate(silver_rows()), params)
    assert failed(run) == {expected}
    result = next(r for r in run.results if r.name == expected)
    assert result.blocking and suites.exceptions_of(result) == rows


def test_future_tolerance_is_inclusive(params):
    frame = silver_rows()
    frame.loc[1, "event_time"] = frame.loc[1, "kafka_timestamp"] + timedelta(seconds=params.future_tolerance_s)
    assert failed(run_silver(frame, params)) == set()


def test_silver_decode_status_is_read_from_bronze(params):
    assert failed(run_silver(silver_rows(), params, status="DECODE_ERROR")) == {"silver.decode_status_ok"}


def test_silver_key_missing_in_bronze_fails(params):
    frame = silver_rows()
    bronze = bronze_status_of(frame).iloc[:2]  # the third key is not in Bronze
    assert failed(run_silver(frame, params, bronze=bronze)) == {"silver.decode_status_ok"}


def test_hex_token_is_not_a_clear_pan(params):
    frame = silver_rows()
    frame.loc[0, "pan_token"] = "ab" + "1234567890123456" + "cd" * 23  # digit run touching letters
    assert failed(run_silver(frame, params)) == set()


# (text, contains a clear PAN?) for the no-clear-PAN pattern: 13 to 19 digits that
# touch neither a digit nor a letter. Separated groups ("4111 1111 ...") are NOT this
# pattern's job (redact() covers them in the reports).
NO_CLEAR_PAN_CASES = [
    (CONTROL_PAN, True),                       # 16 digits alone
    (f"x {CONTROL_PAN} y", True),              # bounded by spaces
    (f"city-{CONTROL_PAN}", True),             # bounded by a hyphen
    ("4" * 13, True),                          # shortest card number
    ("4" * 19, True),                          # longest card number
    ("4" * 12, False),                         # too short
    ("4" * 20, False),                         # too long: not a card number
    ("ab1234567890123456cd", False),           # hex token: the run touches letters
    ("a1234567890123456", False),
    ("1234567890123456z", False),
    ("transactions-0-12345", False),           # Bronze key
    ("4111 1111 1111 1111", False),            # separated groups
    ("", False),
    ("Paris", False),
]
# The pattern before step 4's fix k (capturing groups): same matches expected.
CAPTURING_PATTERN = r"(^|[^0-9A-Za-z])[0-9]{13,19}([^0-9A-Za-z]|$)"


def test_no_clear_pan_regex_keeps_its_meaning():
    import re

    assert re.compile(suites.NO_CLEAR_PAN_REGEX).groups == 0
    for text, expected in NO_CLEAR_PAN_CASES:
        assert bool(re.search(suites.NO_CLEAR_PAN_REGEX, text)) is expected, text
        assert bool(re.search(CAPTURING_PATTERN, text)) is expected, text


def test_no_clear_pan_regex_on_arrow_strings_without_warning():
    """pandas 3 string columns are matched by RE2 (pyarrow): same result, and no
    "has match groups" warning (any warning fails the test)."""
    import warnings

    texts = pd.Series([text for text, _ in NO_CLEAR_PAN_CASES], dtype="str")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        found = texts.str.contains(suites.NO_CLEAR_PAN_REGEX, regex=True)
    assert found.tolist() == [expected for _, expected in NO_CLEAR_PAN_CASES]


def test_clear_pan_in_masked_column_fails_both_checks(params):
    run = run_silver(_set("pan_masked", CONTROL_PAN)(silver_rows()), params)
    assert failed(run) == {"silver.pan_masked_format", "silver.no_clear_pan[pan_masked]"}


def test_empty_silver_is_a_warning_only(params):
    run = run_silver(silver_rows().iloc[0:0].copy(), params)
    assert failed(run) == {"silver.row_count"}
    assert not [r for r in run.results if r.blocking]


# ---------------------------------------------------------------- one faulty quarantine row
REJECTED_FAULTS = [
    ("inconsistent_decode", "decode_status", "DECODE_ERROR", "quarantine_rejected.decode_consistent"),
    ("empty_reasons", "rejection_reasons", [], "quarantine_rejected.reasons_len"),
    ("unknown_reason", "rejection_reasons", ["NOT_A_CODE"], "quarantine_rejected.reason_in_codes"),
    ("clear_pan", "city", CONTROL_PAN, "quarantine_rejected.no_clear_pan[city]"),
]


@pytest.mark.parametrize("label, column, value, expected", REJECTED_FAULTS, ids=[f[0] for f in REJECTED_FAULTS])
def test_rejected_fault_fails_exactly_its_expectation(params, label, column, value, expected):
    rows = rejected_dicts()
    rows[0][column] = value
    assert failed(run_rejected(rows, params)) == {expected}


def test_decode_error_without_its_reason_is_inconsistent(params):
    rows = rejected_dicts()
    rows[1]["rejection_reasons"] = ["AMOUNT_NOT_POSITIVE"]  # decode_status DECODE_ERROR kept
    assert failed(run_rejected(rows, params)) == {"quarantine_rejected.decode_consistent"}


def test_duplicate_without_duplicate_of_fails():
    rows = duplicate_dicts()
    rows[0]["duplicate_of"] = None
    assert failed(run_duplicates(rows)) == {"quarantine_duplicates.not_null[duplicate_of]"}


def test_duplicate_with_another_reason_fails():
    rows = duplicate_dicts()
    rows[0]["reason"] = "OTHER"
    assert failed(run_duplicates(rows)) == {"quarantine_duplicates.reason"}


def test_duplicate_key_twice_fails():
    rows = duplicate_dicts() * 2
    assert failed(run_duplicates(rows)) == {"quarantine_duplicates.unique[bronze_record_id]"}


# ---------------------------------------------------------------- no PAN in the outputs
def test_reports_never_carry_the_clear_pan(params):
    run = run_silver(_set("city", CONTROL_PAN)(silver_rows()), params)
    result = next(r for r in run.results if r.name == "silver.no_clear_pan[city]")
    assert result.sample is None  # sensitive check: no failing value kept
    text = json.dumps([r.__dict__ for r in run.results], default=str) + json.dumps(run.raw, default=str)
    assert CONTROL_PAN not in text


def test_redact_hides_pan_like_runs():
    assert suites.redact({"a": f"x {CONTROL_PAN} y", "b": ["4111 1111 1111 1111"], "c": 3}) == {
        "a": "x [REDACTED] y", "b": ["[REDACTED]"], "c": 3}
    assert suites.redact("transactions-0-12345") == "transactions-0-12345"
