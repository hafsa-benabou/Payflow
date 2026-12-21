"""AMOUNT_OUTLIER measured on generated cards with a history (decision 1b, step 5).

Deterministic (fixed seed, simulated clock, small pool), in memory: nothing sent to
Kafka, no PAN written. The proof docs/preuves/etape5_outlier_simulation.json is
written by .\\pf.ps1 fraud-sim; this test checks the criteria and that the proof is
up to date (same numbers).
"""

from __future__ import annotations

import json
import re
import time

import pytest

from payflow.fraud.alert import AMOUNT_OUTLIER
from payflow.fraud.simulate import PROOF_FILE, simulate


@pytest.fixture(scope="module")
def result():
    start = time.perf_counter()
    value = simulate()
    value["_seconds"] = time.perf_counter() - start
    return value


def test_simulation_is_fast(result):
    assert result["_seconds"] < 30


def test_cards_have_a_history(result):
    assert result["unique_tx_per_card"]["p50"] >= 2 * 10


def test_amount_outlier_recall_on_detectable_is_100_percent(result):
    m = result["rules"][AMOUNT_OUTLIER]
    assert m["detectable"] >= 50
    assert m["detectable_alerted"] == m["detectable"] and m["recall_detectable"] == 1.0
    assert result["amount_outlier_detectable_missed"] == 0
    # Precision is measured, not a criterion: it is in the proof and in the docs.
    assert m["precision"] is not None


def test_simulation_is_deterministic_and_the_proof_is_up_to_date(result):
    again = simulate()
    current = {k: v for k, v in result.items() if k != "_seconds"}
    assert again == current
    if PROOF_FILE.exists():
        assert json.loads(PROOF_FILE.read_text(encoding="utf-8")) == json.loads(json.dumps(current))


def strings(value):
    """Every string of a JSON-like value (keys included)."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield str(key)
            yield from strings(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from strings(item)


def test_no_pan_in_the_proof(result):
    proof = {k: v for k, v in result.items() if k != "_seconds"}
    assert "card_pan" not in json.dumps(proof)
    # A PAN is a string: the numbers of the proof (floats, counts) are not checked.
    pan = re.compile(r"(?:^|[^0-9A-Za-z])[0-9]{13,19}(?:[^0-9A-Za-z]|$)")
    assert not any(pan.search(text) for text in strings(proof))
