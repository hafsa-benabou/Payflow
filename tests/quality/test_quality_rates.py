"""Rates and confusion matrix on a synthetic set whose result is known."""

from __future__ import annotations

import pandas as pd
import pytest

from payflow.quality import rates

# key -> (kafka_key, anomaly_type_injected, outcome)
SYNTHETIC = {
    "k1": (None, None, "VALID"),
    "k2": (None, None, "VALID"),
    "k3": (None, None, "VALID"),
    "k4": (None, None, "VALID"),
    "k5": (None, "LATE_EVENT", "VALID"),
    "k6": (None, "NON_POSITIVE_AMOUNT", "AMOUNT_NOT_POSITIVE"),
    "k7": (None, "INVALID_CURRENCY", "CURRENCY_NOT_ALLOWED"),
    "k8": (None, "DUPLICATE", "DUPLICATE"),
    "k9": ("poison", None, "DECODE_ERROR"),
    "k10": (None, "MISSING_MERCHANT", "MERCHANT_MISSING"),
}


def report(changes=None, poison_emitted=1):
    data = {k: list(v) for k, v in SYNTHETIC.items()}
    for key, outcome in (changes or {}).items():
        data[key][2] = outcome
    keys = pd.Series(list(data))
    types = rates.injected_types(pd.Series([v[0] for v in data.values()], dtype="object"),
                                 pd.Series([v[1] for v in data.values()], dtype="object"))
    actual = pd.Series([v[2] for v in data.values()])
    rejected = sum(1 for v in data.values() if v[2] not in ("VALID", "DUPLICATE"))
    duplicates = sum(1 for v in data.values() if v[2] == "DUPLICATE")
    return rates.compute(keys, types, actual, rejected, duplicates, poison_emitted)


def criterion(result, prefix):
    return next(c for c in result.criteria if c["name"].startswith(prefix))


def test_injected_types():
    types = rates.injected_types(pd.Series(["poison", None, "x"], dtype="object"),
                                 pd.Series([None, None, "LATE_EVENT"], dtype="object"))
    assert list(types) == ["POISON", "NONE", "LATE_EVENT"]


def test_outcomes():
    out = rates.outcomes(pd.Series(["a", "b", "c", "d"]), {"a"}, {"b"}, {"c": ["CURRENCY_NOT_ALLOWED", "COUNTRY_NOT_ALLOWED"]})
    assert list(out) == ["VALID", "DUPLICATE", "CURRENCY_NOT_ALLOWED+COUNTRY_NOT_ALLOWED", "MISSING"]


def test_known_result():
    result = report()
    assert result.ok
    assert result.matrix["NONE"] == {"VALID": 4}
    assert result.matrix["POISON"] == {"DECODE_ERROR": 1}
    assert result.recall["INVALID_CURRENCY"] == 1.0 and result.recall["INVALID_COUNTRY"] is None
    assert result.precision["CURRENCY_NOT_ALLOWED"] == 1.0
    assert result.false_positives == [] and result.false_negatives == []
    # 3 injected anomalies meant to be rejected + 1 poison, out of 10 rows.
    assert result.rates["rejection"] == {"expected_rows": 4, "measured_rows": 4, "expected_pct": 40.0,
                                         "measured_pct": 40.0, "gap_points": 0.0}
    assert result.rates["duplicate"]["expected_pct"] == 10.0
    assert result.poison == {"emitted": 1, "in_bronze": 1, "detected": 1}
    assert criterion(result, "recall[INVALID_COUNTRY]")["ok"] is None  # no such row: not checked


def test_false_positive_is_listed_with_its_key():
    result = report({"k2": "CHANNEL_NOT_ALLOWED"})
    assert not result.ok
    assert [fp["bronze_record_id"] for fp in result.false_positives] == ["k2"]
    assert result.false_positives[0]["unexpected_detectors"] == ["CHANNEL_NOT_ALLOWED"]
    assert result.rates["rejection"]["gap_points"] == pytest.approx(10.0)
    assert criterion(result, "false positives")["ok"] is False


def test_extra_detector_on_a_detected_row_is_a_false_positive():
    result = report({"k7": "COUNTRY_NOT_ALLOWED+CURRENCY_NOT_ALLOWED"})
    assert result.recall["INVALID_CURRENCY"] == 1.0
    assert [fp["unexpected_detectors"] for fp in result.false_positives] == [["COUNTRY_NOT_ALLOWED"]]


def test_missed_anomaly_breaks_recall():
    result = report({"k7": "VALID"})
    assert result.recall["INVALID_CURRENCY"] == 0.0
    assert [fn["bronze_record_id"] for fn in result.false_negatives] == ["k7"]
    assert criterion(result, "recall[INVALID_CURRENCY]")["ok"] is False
    assert not result.ok


def test_late_event_rejected_is_a_false_positive():
    result = report({"k5": "EVENT_TIME_IN_FUTURE"})
    assert [fp["bronze_record_id"] for fp in result.false_positives] == ["k5"]


def test_poison_count_mismatch_fails():
    assert criterion(report(poison_emitted=2), "poison detected = poison emitted")["ok"] is False
    assert criterion(report(poison_emitted=None), "poison detected = poison emitted")["ok"] is None
    assert report(poison_emitted=None).ok  # unknown emitted count: reported, not failing
