"""config/silver_rules.yaml must stay consistent with the data contract of the generator.

The Silver job only reads the YAML file; these tests catch a drift between that file
and generator/reference_data.py (a new currency, a changed anomaly shift, a typo).
"""

from decimal import Decimal

import pytest

from generator import reference_data as ref
from payflow.common.classification import REJECTION_CODES, check_rejection_codes
from payflow.common.settings import SILVER_RULES_FILE, load_silver_rules


@pytest.fixture(scope="module")
def rules():
    return load_silver_rules(SILVER_RULES_FILE)


def test_allowed_currencies_match_reference_data(rules):
    assert set(rules.allowed_values["currency"]) == set(ref.VALID_CURRENCIES)


def test_allowed_countries_match_reference_data(rules):
    assert set(rules.allowed_values["country"]) == set(ref.VALID_COUNTRIES)


def test_allowed_channels_and_statuses_match_reference_data(rules):
    assert set(rules.allowed_values["channel"]) == set(ref.CHANNELS)
    assert set(rules.allowed_values["status"]) == set(ref.STATUSES)


def test_injected_invalid_values_are_outside_the_allowed_lists(rules):
    assert not set(ref.INVALID_CURRENCY_VALUES) & set(rules.allowed_values["currency"])
    assert not set(ref.INVALID_COUNTRY_VALUES) & set(rules.allowed_values["country"])


def test_future_tolerance_catches_every_injected_future_event(rules):
    # Injected FUTURE events are 1 to 24 h ahead: the tolerance must stay below 1 h.
    assert rules.future_tolerance_minutes < ref.FUTURE_SHIFT_HOURS[0] * 60


def test_late_threshold_catches_every_injected_late_event(rules):
    # Injected LATE events are 2 to 6 h behind: the threshold must stay below 2 h.
    assert rules.late_threshold_minutes < ref.LATE_SHIFT_HOURS[0] * 60


def test_validated_thresholds(rules):
    # Values validated for step 3: FUTURE beyond +5 min, late beyond -1 h.
    assert rules.future_tolerance_minutes == 5
    assert rules.late_threshold_minutes == 60


def test_invalid_file_fails_loudly(tmp_path):
    bad = tmp_path / "silver_rules.yaml"
    bad.write_text("future_tolerance_minutes: -5\nlate_threshold_minutes: 60\nallowed_values: {}\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_silver_rules(bad)


# --- step 4: the YAML is also the source of the Great Expectations parameters ----
def test_rejection_codes_match_the_classification_code(rules):
    # check_rejection_codes() stops the Silver job if they differ: catch it earlier.
    assert set(rules.rejection_codes) == set(REJECTION_CODES)
    check_rejection_codes(rules)


def test_amount_bounds(rules):
    assert rules.amount_min_exclusive == Decimal("0")
    # Plausibility ceiling of GX: far above the injected outliers (mean + 10 sigma of
    # a profile), below the decimal(12,2) limit.
    assert Decimal("100000") <= rules.quality_amount_max < Decimal("10000000000")


@pytest.mark.parametrize("section, message", [
    ("amount:\n  min_exclusive: 0\n", "'quality.amount_max' is missing"),
    ("quality:\n  amount_max: 1000\n", "'amount.min_exclusive' is missing"),
])
def test_missing_amount_section_names_the_key(tmp_path, section, message):
    base = ("future_tolerance_minutes: 5\nlate_threshold_minutes: 60\n"
            "allowed_values: {currency: [MAD], country: [MA], channel: [POS], status: [APPROVED]}\n"
            "rejection_codes: [AMOUNT_NOT_POSITIVE]\n")
    path = tmp_path / "silver_rules.yaml"
    path.write_text(base + section, encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_silver_rules(path)


def test_unknown_rejection_code_stops_the_classification(rules, tmp_path):
    path = tmp_path / "silver_rules.yaml"
    path.write_text(SILVER_RULES_FILE.read_text(encoding="utf-8").replace("  - DECODE_ERROR", "  - DECODE_FAILED"),
                    encoding="utf-8")
    with pytest.raises(ValueError, match="differ from"):
        check_rejection_codes(load_silver_rules(path))
