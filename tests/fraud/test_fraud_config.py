"""config/fraud_rules.yaml: validation, and equality with generator/reference_data.py.

The engine reads the YAML file only (the generator package is not mounted in the
Spark container): these tests catch a drift between the copy and the generator.
"""

from __future__ import annotations

import math
from decimal import Decimal
from itertools import combinations

import pytest

from generator import reference_data as ref
from generator.scenarios import TransactionGenerator
from payflow.fraud.config import FRAUD_RULES_FILE, load_fraud_rules
from payflow.fraud.geo import haversine_km


def test_fx_table_equals_reference_data(rules):
    assert rules.fx_to_mad == {currency: Decimal(str(rate)) for currency, rate in ref.FX_TO_MAD.items()}


def test_city_centres_equal_reference_data(rules):
    assert rules.cities == {city.name: (city.latitude, city.longitude) for city in ref.CITIES}


def test_haversine_equals_reference_data(rules):
    for (a, ca), (b, cb) in combinations(rules.cities.items(), 2):
        assert haversine_km(*ca, *cb) == ref.haversine_km(*ca, *cb), (a, b)


def test_thresholds_match_the_generator_design(rules):
    assert rules.velocity_min_count == ref.VELOCITY_MIN_COUNT
    assert rules.velocity_window_seconds == ref.VELOCITY_WINDOW_SECONDS
    assert rules.outlier_min_history == ref.AMOUNT_HISTORY_MIN
    # Normal amounts are capped at 3 sigma of the profile, outliers start at 6 sigma.
    assert rules.outlier_z_threshold == ref.AMOUNT_NORMAL_MAX_SIGMA < ref.AMOUNT_OUTLIER_SIGMA[0]
    # Normal trips stay below 500 km/h, injected geo frauds are above 900 km/h.
    assert rules.geo_max_speed_kmh == ref.NORMAL_MAX_SPEED_KMH < ref.GEO_FRAUD_MIN_SPEED_KMH
    assert rules.geo_channels == ref.PHYSICAL_CHANNELS


def test_duplicate_filter_covers_the_generator_down_to_035_tx_per_second(rules):
    # A copy is taken among the last N normal events of the generator (all cards). At
    # a rate r, they span N / r seconds, i.e. at most N / r / 180 s payments of a card.
    recent_normals = TransactionGenerator()._recent_normals.maxlen
    assert recent_normals == 1000
    assert math.ceil(recent_normals / 0.35 / ref.MIN_GAP_SECONDS) <= rules.recent_transaction_ids


def test_decision_of_the_position_after_an_alert(rules):
    # Decision of 2026-12-20 (docs/etape-5-fraude.md): the original rule, the latest
    # card-present payment is the position even when it is alerted (the other setting
    # caused a cascade of 1 171 false positives in the simulation).
    assert rules.geo_update_position_on_alert is True


VALID = FRAUD_RULES_FILE.read_text(encoding="utf-8")


@pytest.mark.parametrize("old, new, message", [
    ("  min_count: 5", "  min_count: 0", "velocity.min_count"),
    ("  window_seconds: 600", "  window_seconds: ten", "velocity.window_seconds"),
    ("  z_threshold: 3.0", "  z_threshold: -3", "amount_outlier.z_threshold"),
    ("  max_speed_kmh: 500.0", "  max_speed_kmh: .nan", "geo_impossible.max_speed_kmh"),
    ("  channels: [POS, ATM]", "  channels: [POS, KIOSK]", "not allowed channels"),
    ("  update_position_on_alert: true", "  update_position_on_alert: no-thanks", "update_position_on_alert"),
    ("  AED: 2.5\n", "", "no rate for the allowed currencies"),
    ("  EUR: 10.8", "  EUR: 0", "fx_to_mad.EUR"),
    ('  "Paris": [48.8566, 2.3522]', '  "Paris": [148.8566, 2.3522]', "out of range"),
    ('engine_version: "1.0.0"', 'engine_version: ""', "engine_version"),
])
def test_invalid_file_fails_loudly(tmp_path, old, new, message):
    assert old in VALID
    path = tmp_path / "fraud_rules.yaml"
    path.write_text(VALID.replace(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_fraud_rules(path)


def test_missing_section_names_it(tmp_path):
    path = tmp_path / "fraud_rules.yaml"
    path.write_text('engine_version: "1.0.0"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="section"):
        load_fraud_rules(path)
