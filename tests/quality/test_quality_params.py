"""Parameters of the suites come from config/silver_rules.yaml, and a missing key
fails cleanly (ValueError naming the key), before any read of the lake."""

from __future__ import annotations

import pytest
import yaml

from payflow.common.classification import REJECTION_CODES
from payflow.common.settings import SILVER_RULES_FILE
from payflow.quality.params import load_params


def test_parameters_come_from_the_yaml(params):
    raw = yaml.safe_load(SILVER_RULES_FILE.read_text(encoding="utf-8"))
    assert params.currencies == tuple(raw["allowed_values"]["currency"])
    assert params.countries == tuple(raw["allowed_values"]["country"])
    assert params.future_tolerance_s == raw["future_tolerance_minutes"] * 60
    assert params.amount_min_exclusive == float(raw["amount"]["min_exclusive"])
    assert params.amount_max == float(raw["quality"]["amount_max"])
    assert set(params.rejection_codes) == set(REJECTION_CODES)


def _write_without(tmp_path, drop):
    raw = yaml.safe_load(SILVER_RULES_FILE.read_text(encoding="utf-8"))
    drop(raw)
    path = tmp_path / "silver_rules.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return path


MISSING = [
    ("quality", lambda r: r.pop("quality"), "quality.amount_max"),
    ("amount", lambda r: r.pop("amount"), "amount.min_exclusive"),
    ("rejection_codes", lambda r: r.pop("rejection_codes"), "rejection_codes"),
    ("currency_list", lambda r: r["allowed_values"].pop("currency"), "allowed_values is missing ['currency']"),
    ("tolerance", lambda r: r.pop("future_tolerance_minutes"), "future_tolerance_minutes"),
]


@pytest.mark.parametrize("label, drop, message", MISSING, ids=[m[0] for m in MISSING])
def test_missing_key_fails_cleanly(tmp_path, label, drop, message):
    with pytest.raises(ValueError, match=message.replace("[", r"\[").replace("]", r"\]")):
        load_params(_write_without(tmp_path, drop))
