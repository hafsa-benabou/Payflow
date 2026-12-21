"""The three rules of process_card(), their state and their independence from the
micro-batch split (host, pure Python)."""

from __future__ import annotations

import random
from collections import Counter, defaultdict

import pytest

from payflow.fraud.alert import AMOUNT_OUTLIER, GEO_IMPOSSIBLE, VELOCITY
from payflow.fraud.geo import haversine_km
from payflow.fraud.rules import CardState, process_card

MINUTE = 60


def fired(alerts, rule=None):
    """[(transaction_id, rule)] of the alerts, optionally for one rule."""
    return [(a.transaction_id, a.rule) for a in alerts if rule is None or a.rule == rule]


# --------------------------------------------------------------------------- VELOCITY
def test_velocity_four_in_ten_minutes_is_not_an_alert(rules, make_tx):
    txs = [make_tx(i, i * 30, channel="ECOM") for i in range(4)]
    alerts, state = process_card(None, txs, rules)
    assert fired(alerts) == []
    assert len(state.velocity_times_us) == 4


def test_velocity_fifth_in_ten_minutes_alerts_on_the_fifth_only(rules, make_tx):
    txs = [make_tx(i, i * 30, channel="ECOM") for i in range(6)]
    alerts, _ = process_card(None, txs, rules)
    assert fired(alerts) == [("tx-000004", VELOCITY), ("tx-000005", VELOCITY)]
    assert [a.metric_value for a in alerts] == [5.0, 6.0] and alerts[0].threshold == 5.0


def test_velocity_window_includes_a_transaction_exactly_ten_minutes_before(rules, make_tx):
    # [t - 600 s, t] with BOTH bounds included (config/fraud_rules.yaml).
    exact = [make_tx(i, s, channel="ECOM") for i, s in enumerate((0, 150, 300, 450, 600))]
    assert fired(process_card(None, exact, rules)[0]) == [("tx-000004", VELOCITY)]
    # One microsecond later, the first one is out of the window: 4 only.
    later = [make_tx(i, s, channel="ECOM") for i, s in enumerate((0, 150, 300, 450, 600.000001))]
    assert fired(process_card(None, later, rules)[0]) == []


def test_velocity_purges_old_times_from_the_state(rules, make_tx):
    txs = [make_tx(0, 0, channel="ECOM"), make_tx(1, 20 * MINUTE, channel="ECOM")]
    _, state = process_card(None, txs, rules)
    assert len(state.velocity_times_us) == 1


# --------------------------------------------------------------------------- AMOUNT_OUTLIER
def history(make_tx, amounts, currency="MAD"):
    """Payments 20 min apart (no velocity), same city (no geo)."""
    return [make_tx(i, i * 20 * MINUTE, amount=a, currency=currency) for i, a in enumerate(amounts)]


# Mean 100, sum of squared deviations 900: sample std = sqrt(900 / 9) = 10 EXACTLY,
# also in the Welford floating-point steps (115, 85, 115, 85 then 100s).
EXACT_STD_10 = ["115.00", "85.00", "115.00", "85.00"] + ["100.00"] * 6


def test_outlier_needs_ten_past_transactions(rules, make_tx):
    nine = history(make_tx, ["90.00", "110.00"] * 4 + ["100.00"])
    assert len(nine) == 9
    alerts, _ = process_card(None, nine + [make_tx(9, 9 * 20 * MINUTE, amount="1000.00")], rules)
    assert fired(alerts, AMOUNT_OUTLIER) == []
    alerts, _ = process_card(None, history(make_tx, EXACT_STD_10) + [make_tx(10, 200 * MINUTE, amount="1000.00")], rules)
    assert fired(alerts, AMOUNT_OUTLIER) == [("tx-000010", AMOUNT_OUTLIER)]
    assert alerts[0].metric_value == pytest.approx(90.0) and alerts[0].threshold == 3.0


def test_outlier_z_equal_to_three_does_not_alert(rules, make_tx):
    base = history(make_tx, EXACT_STD_10)
    _, state = process_card(None, base, rules)
    assert (state.outlier_n, state.outlier_mean, state.outlier_m2) == (10, 100.0, 900.0)
    at_three = make_tx(10, 200 * MINUTE, amount="130.00")       # z = 30 / 10 = 3.0
    above = make_tx(10, 200 * MINUTE, amount="130.01")          # z = 3.001
    assert fired(process_card(state, [at_three], rules)[0], AMOUNT_OUTLIER) == []
    assert fired(process_card(state, [above], rules)[0], AMOUNT_OUTLIER) == [("tx-000010", AMOUNT_OUTLIER)]


def test_outlier_zero_std_does_not_alert(rules, make_tx):
    flat = history(make_tx, ["100.00"] * 10) + [make_tx(10, 200 * MINUTE, amount="5000.00")]
    alerts, state = process_card(None, flat, rules)
    assert fired(alerts, AMOUNT_OUTLIER) == []
    assert state.outlier_n == 11  # not alerted: it joins the profile


def test_alerted_outlier_does_not_update_the_profile(rules, make_tx):
    _, before = process_card(None, history(make_tx, EXACT_STD_10), rules)
    first, after = process_card(before, [make_tx(10, 200 * MINUTE, amount="1000.00")], rules)
    assert fired(first, AMOUNT_OUTLIER) and (after.outlier_n, after.outlier_mean, after.outlier_m2) == (10, 100.0, 900.0)
    second, _ = process_card(after, [make_tx(11, 220 * MINUTE, amount="1000.00")], rules)
    assert [a.metric_value for a in second] == [first[0].metric_value]  # same profile, same z


def test_outlier_compares_amounts_in_mad(rules, make_tx):
    _, state = process_card(None, history(make_tx, EXACT_STD_10), rules)
    # 12.00 EUR = 129.60 MAD: z = 2.96, no alert. As a raw number (12) it would be z = -8.8.
    alerts, _ = process_card(state, [make_tx(10, 200 * MINUTE, amount="12.00", currency="EUR")], rules)
    assert fired(alerts, AMOUNT_OUTLIER) == []
    # 12.10 EUR = 130.68 MAD: z = 3.068 > 3.
    alerts, _ = process_card(state, [make_tx(10, 200 * MINUTE, amount="12.10", currency="EUR")], rules)
    assert [round(a.metric_value, 3) for a in alerts if a.rule == AMOUNT_OUTLIER] == [3.068]


# --------------------------------------------------------------------------- GEO_IMPOSSIBLE
def casa_rabat_km(rules):
    return haversine_km(*rules.cities["Casablanca"], *rules.cities["Rabat"])


@pytest.mark.parametrize("speed, alerts_expected", [(499.0, False), (501.0, True)])
def test_geo_threshold_500_kmh(rules, make_tx, speed, alerts_expected):
    seconds = casa_rabat_km(rules) / speed * 3600
    txs = [make_tx(0, 0, city="Casablanca"), make_tx(1, seconds, city="Rabat")]
    alerts = fired(process_card(None, txs, rules)[0], GEO_IMPOSSIBLE)
    assert alerts == ([("tx-000001", GEO_IMPOSSIBLE)] if alerts_expected else [])


def test_geo_ignores_ecom_which_never_moves_the_card(rules, make_tx):
    txs = [make_tx(0, 0, city="Casablanca"), make_tx(1, 60, city="Paris", channel="ECOM"),
           make_tx(2, 400, city="Casablanca")]
    alerts, state = process_card(None, txs, rules)
    assert fired(alerts, GEO_IMPOSSIBLE) == []
    assert (state.geo_lat, state.geo_lon) == rules.cities["Casablanca"]


def test_geo_zero_delta_uses_the_one_second_floor(rules, make_tx):
    far = [make_tx(0, 0, city="Casablanca"), make_tx(1, 0, city="Rabat")]
    alerts = [a for a in process_card(None, far, rules)[0] if a.rule == GEO_IMPOSSIBLE]
    assert len(alerts) == 1 and alerts[0].metric_value == pytest.approx(casa_rabat_km(rules) * 3600)
    same_city = [make_tx(0, 0, city="Rabat"), make_tx(1, 0, city="Rabat")]
    assert fired(process_card(None, same_city, rules)[0], GEO_IMPOSSIBLE) == []


def test_geo_late_event_uses_absolute_delta_and_does_not_move_the_card(rules, make_tx):
    # Late payment in Paris, event time 5 h BEFORE the current position (Casablanca):
    # |dt| = 5 h -> ~380 km/h, no alert; with t - previous floored at 1 s it would alert.
    txs = [make_tx(0, 10 * 3600, city="Casablanca"), make_tx(1, 5 * 3600, city="Paris"),
           make_tx(2, 10 * 3600 + 200, city="Casablanca")]
    alerts, state = process_card(None, txs, rules)
    assert fired(alerts, GEO_IMPOSSIBLE) == []
    assert (state.geo_lat, state.geo_lon) == rules.cities["Casablanca"]


@pytest.mark.parametrize("update, third_alerts", [(False, False), (True, True)])
def test_geo_position_after_an_alert_follows_the_configuration(rules_with, make_tx, update, third_alerts):
    rules = rules_with(geo_update_position_on_alert=update)
    txs = [make_tx(0, 0, city="Casablanca"), make_tx(1, 600, city="Paris"), make_tx(2, 1200, city="Casablanca")]
    alerts = fired(process_card(None, txs, rules)[0], GEO_IMPOSSIBLE)
    expected = [("tx-000001", GEO_IMPOSSIBLE)] + ([("tx-000002", GEO_IMPOSSIBLE)] if third_alerts else [])
    assert alerts == expected


def test_geo_unknown_city_is_counted_and_ignored(rules, make_tx):
    stats = Counter()
    txs = [make_tx(0, 0, city="Casablanca"), make_tx(1, 1, city="Atlantis")]
    alerts, state = process_card(None, txs, rules, stats)
    assert fired(alerts, GEO_IMPOSSIBLE) == [] and stats["geo_unknown_city"] == 1
    assert state.geo_time_us == txs[0]["event_time_us"]


# --------------------------------------------------------------------------- duplicates
def test_duplicate_transaction_is_ignored_and_counted(rules, make_tx):
    stats = Counter()
    first = make_tx(0, 0, channel="ECOM")
    copy = dict(make_tx(1, 0.5, channel="ECOM"), transaction_id=first["transaction_id"])
    _, state = process_card(None, [first, copy], rules, stats)
    assert (stats["processed"], stats["duplicates_ignored"]) == (1, 1)
    assert len(state.velocity_times_us) == 1


def test_duplicate_filter_keeps_the_last_sixteen_ids(rules, make_tx):
    # Documented limit: a copy arriving after 16 other transactions of the card is
    # processed again (phase 0: copies always arrive right after their original).
    assert rules.recent_transaction_ids == 16
    txs = [make_tx(i, i * 20 * MINUTE) for i in range(17)]
    late_copy = dict(make_tx(17, 17 * 20 * MINUTE), transaction_id=txs[0]["transaction_id"])
    stats = Counter()
    _, state = process_card(None, txs + [late_copy], rules, stats)
    assert stats["duplicates_ignored"] == 0 and len(state.recent_ids) == 16


# --------------------------------------------------------------------------- state and split
def test_state_round_trip(rules, make_tx):
    txs = history(make_tx, EXACT_STD_10)
    _, state = process_card(None, txs, rules)
    row = state.to_row()
    assert CardState.from_row(row) == state
    assert CardState.from_row(row).to_row() == row
    assert CardState.from_row(None) == CardState()


def test_input_state_is_never_modified(rules, make_tx):
    _, state = process_card(None, history(make_tx, EXACT_STD_10), rules)
    snapshot = state.to_row()
    process_card(state, [make_tx(10, 200 * MINUTE, amount="1000.00")], rules)
    assert state.to_row() == snapshot


@pytest.fixture(scope="module")
def simulated_cards():
    """Realistic cards from the generator (in memory, simulated clock, no PAN kept)."""
    from payflow.common.settings import load_silver_rules
    from payflow.fraud.simulate import SimulationParameters, generate

    txs, _, _ = generate(SimulationParameters(seed=7, rate=0.5, pool_size=120, duration_s=4 * 3600), load_silver_rules())
    cards = defaultdict(list)
    for tx in txs:
        cards[tx["card_token"]].append(tx)
    return list(cards.values())


def test_alerts_do_not_depend_on_the_micro_batch_split(rules, simulated_cards):
    shuffler = random.Random(11)
    total_alerts = 0
    for card in simulated_cards:
        whole, whole_state = process_card(None, card, rules)
        # Random cut points, the state carried through to_row()/from_row() as Spark does,
        # and each piece shuffled (process_card sorts by partition and offset).
        cuts = sorted(shuffler.sample(range(1, len(card)), k=min(4, len(card) - 1)))
        pieces = [card[a:b] for a, b in zip([0] + cuts, cuts + [len(card)])]
        row, split = None, []
        for piece in pieces:
            piece = piece[:]
            shuffler.shuffle(piece)
            alerts, state = process_card(row, piece, rules)
            split.extend(alerts)
            row = state.to_row()
        assert split == whole
        assert CardState.from_row(row) == whole_state
        total_alerts += len(whole)
    assert total_alerts > 0  # the data does exercise the rules
