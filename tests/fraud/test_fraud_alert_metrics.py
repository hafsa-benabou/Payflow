"""Alert identifier and record (no PAN), evaluation metrics (host, pure Python)."""

from __future__ import annotations

import hashlib
import json
import re

import pytest

from generator.scenarios import TransactionGenerator
from payflow.common.settings import FORBIDDEN_COLUMNS
from payflow.fraud.alert import ALERT_FIELDS, AMOUNT_OUTLIER, GEO_IMPOSSIBLE, RULES, VELOCITY, alert_id, make_alert, to_record
from payflow.fraud.metrics import duplicate_count, ratio, rule_metrics
from payflow.fraud.simulate import _engine_tx

# 13 to 19 digits in a row, not glued to other letters or digits (same meaning as the
# NO_CLEAR_PAN_REGEX of the step 4 quality suites).
CLEAR_PAN = re.compile(r"(?:^|[^0-9A-Za-z])[0-9]{13,19}(?:[^0-9A-Za-z]|$)")


def test_alert_id_is_sha256_of_transaction_and_rule():
    expected = hashlib.sha256(b"9b2f6c1e-0000-4000-8000-000000000001|VELOCITY").hexdigest()
    assert alert_id("9b2f6c1e-0000-4000-8000-000000000001", VELOCITY) == expected
    assert alert_id("t1", VELOCITY) != alert_id("t1", GEO_IMPOSSIBLE) != alert_id("t2", GEO_IMPOSSIBLE)


def test_alert_id_is_stable_across_runs(make_tx):
    tx = make_tx(3, 10)
    a, b = make_alert(tx, AMOUNT_OUTLIER, 4.2, 3.0), make_alert(dict(tx), AMOUNT_OUTLIER, 4.2, 3.0)
    assert a == b
    assert to_record(a, "replay-1", 1, "1.0.0")["alert_id"] == to_record(b, "live-2", 2, "1.0.0")["alert_id"]


def test_alert_record_follows_the_contract_and_carries_no_pan():
    record = TransactionGenerator(seed=5).next_event(1_797_465_600_000)
    pan = record["card_pan"]
    tx = _engine_tx(record, 1_797_465_600_000, offset=42)
    assert "card_pan" not in tx and pan not in json.dumps(tx)
    alert = to_record(make_alert(tx, GEO_IMPOSSIBLE, 912.5, 500.0), "replay-20261220T000000Z", 1, "1.0.0")
    assert tuple(alert) == ALERT_FIELDS
    assert not set(alert) & FORBIDDEN_COLUMNS and not any("pan" in name for name in alert)
    text = json.dumps(alert)
    assert pan not in text and pan[-4:] + '"' not in text
    # A PAN is a string: numbers (timestamps in microseconds have 16 digits) are not checked.
    assert not any(CLEAR_PAN.search(value) for value in alert.values() if isinstance(value, str))
    assert (alert["source_partition"], alert["source_offset"]) == (0, 42)


def test_rules_order():
    assert RULES == ("VELOCITY", "AMOUNT_OUTLIER", "GEO_IMPOSSIBLE")


def test_rule_metrics_definitions():
    labels = {"a": "VELOCITY", "b": "VELOCITY", "c": "VELOCITY", "d": "GEO_IMPOSSIBLE", "e": None, "f": None}
    m = rule_metrics(VELOCITY, alerted_ids=["a", "b", "d", "e"], labels=labels, detectable_ids=["a", "b"])
    assert (m.alerted, m.tp, m.tp_right_type, m.fp, m.labelled, m.fn) == (4, 3, 2, 1, 3, 1)
    assert m.precision == 0.75 and m.precision_right_type == 0.5
    assert m.recall_raw == pytest.approx(2 / 3) and m.recall_detectable == 1.0


def test_rule_with_nothing_to_detect_has_no_recall():
    m = rule_metrics(AMOUNT_OUTLIER, alerted_ids=[], labels={"a": AMOUNT_OUTLIER, "b": None}, detectable_ids=[])
    assert m.recall_detectable is None and m.precision is None and m.recall_raw == 0.0
    assert ratio(0, 0) is None


def test_metrics_refuse_inconsistent_inputs():
    with pytest.raises(ValueError, match="not in the evaluated set"):
        rule_metrics(VELOCITY, ["zz"], {"a": VELOCITY}, [])
    with pytest.raises(ValueError, match="labelled with the rule"):
        rule_metrics(VELOCITY, [], {"a": None}, ["a"])


def test_duplicate_alert_ids_are_counted():
    assert duplicate_count(["x", "y", "z"]) == 0
    assert duplicate_count(["x", "x", "y", "x"]) == 2
