"""The three fraud rules for ONE card: CardState and process_card().

Pure Python (no pyspark, no pandas): the Spark job calls process_card() inside
applyInPandasWithState (grouped by card_token), the offline replay calls it on the
transactions of Silver, the host tests call it directly. Same code, same alerts.

Canonical order: (kafka_partition, kafka_offset). A card always lands on the same
partition (Kafka key = customer_id, 1 customer = 1 card, phase 0: 0 exception), so
this order is the arrival order of the card's transactions. process_card() sorts
its input by it, and the whole state is carried from one call to the next: the
alerts do not depend on how the stream is cut into micro-batches (tested).

Input: Silver-valid transactions only (decoded, no rejection reason), one mapping
per transaction with the keys of TX_FIELDS (times in microseconds since the epoch).
"""

from __future__ import annotations

import bisect
import math
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Iterable, Mapping

from payflow.fraud.alert import AMOUNT_OUTLIER, GEO_IMPOSSIBLE, VELOCITY, Alert, make_alert
from payflow.fraud.config import FraudRules
from payflow.fraud.geo import haversine_km, implied_speed_kmh

# Keys of one input transaction (the Spark job selects exactly these columns).
TX_FIELDS = (
    "transaction_id", "card_token", "customer_id", "event_time_us", "kafka_timestamp_us",
    "kafka_partition", "kafka_offset", "channel", "city", "amount", "currency",
)

# Spark schema of the state (applyInPandasWithState stateStructType), in the order of
# CardState.to_row(). Nullable geo fields: no card-present payment seen yet.
STATE_DDL = (
    "velocity_times_us ARRAY<BIGINT>, outlier_n BIGINT, outlier_mean DOUBLE, outlier_m2 DOUBLE, "
    "geo_lat DOUBLE, geo_lon DOUBLE, geo_time_us BIGINT, recent_ids ARRAY<STRING>"
)


@dataclass
class CardState:
    """Everything the engine remembers about one card (no PAN: the key is the token).

    velocity_times_us  sorted event times still inside the velocity window
    outlier_n/mean/m2  Welford accumulators of the amount profile (MAD, past tx)
    geo_lat/lon/time   last card-present position (city centre) and its event time
    recent_ids         last N transaction_ids, oldest first (duplicate filter)
    """

    velocity_times_us: list[int] = field(default_factory=list)
    outlier_n: int = 0
    outlier_mean: float = 0.0
    outlier_m2: float = 0.0
    geo_lat: float | None = None
    geo_lon: float | None = None
    geo_time_us: int | None = None
    recent_ids: list[str] = field(default_factory=list)

    def to_row(self) -> tuple:
        return (list(self.velocity_times_us), self.outlier_n, self.outlier_mean, self.outlier_m2,
                self.geo_lat, self.geo_lon, self.geo_time_us, list(self.recent_ids))

    @classmethod
    def from_row(cls, row: Iterable[Any] | None) -> CardState:
        """Inverse of to_row() (a tuple, or the Row Spark gives back); None -> empty state."""
        if row is None:
            return cls()
        times, n, mean, m2, lat, lon, geo_time, recent = tuple(row)
        return cls(
            velocity_times_us=[int(t) for t in (times or [])],
            outlier_n=int(n),
            outlier_mean=float(mean),
            outlier_m2=float(m2),
            geo_lat=None if lat is None else float(lat),
            geo_lon=None if lon is None else float(lon),
            geo_time_us=None if geo_time is None else int(geo_time),
            recent_ids=[str(i) for i in (recent or [])],
        )

    def copy(self) -> CardState:
        return CardState.from_row(self.to_row())


def amount_mad(tx: Mapping[str, Any], rules: FraudRules) -> float:
    """Amount converted to MAD. The decimal product is exact; float only for the statistic."""
    currency = tx["currency"]
    rate = rules.fx_to_mad.get(currency)
    if rate is None:  # impossible for a Silver-valid transaction (closed list, checked at load)
        raise ValueError(f"no FX rate for currency {currency!r}")
    return float(Decimal(str(tx["amount"])) * rate)


def _velocity(state: CardState, tx: Mapping[str, Any], rules: FraudRules) -> Alert | None:
    t = int(tx["event_time_us"])
    lower = t - rules.velocity_window_us
    times = state.velocity_times_us
    # Purge what is older than the window of the CURRENT transaction (strictly before
    # t - window). A later transaction has a later or equal window... except a late
    # event, which then sees fewer transactions (documented limit, 19 cases in Silver).
    del times[:bisect.bisect_left(times, lower)]
    bisect.insort(times, t)
    count = bisect.bisect_right(times, t)  # entries in [t - window, t] (purged below lower)
    if count >= rules.velocity_min_count:
        return make_alert(tx, VELOCITY, count, rules.velocity_min_count)
    return None


def _amount_outlier(state: CardState, tx: Mapping[str, Any], rules: FraudRules) -> Alert | None:
    x = amount_mad(tx, rules)
    alert = None
    n = state.outlier_n
    if n >= rules.outlier_min_history:
        std = math.sqrt(state.outlier_m2 / (n - 1))  # sample std (n - 1), n >= 10
        if std > 0:
            z = (x - state.outlier_mean) / std
            if z > rules.outlier_z_threshold:
                alert = make_alert(tx, AMOUNT_OUTLIER, z, rules.outlier_z_threshold)
    if alert is None:
        # Welford update: numerically stable running mean and sum of squared deviations.
        n += 1
        delta = x - state.outlier_mean
        state.outlier_mean += delta / n
        state.outlier_m2 += delta * (x - state.outlier_mean)
        state.outlier_n = n
    return alert


def _geo(state: CardState, tx: Mapping[str, Any], rules: FraudRules, stats: Counter) -> Alert | None:
    if tx["channel"] not in rules.geo_channels:
        return None  # ECOM: no physical position, never moves the card
    coords = rules.cities.get(tx["city"])
    if coords is None:
        stats["geo_unknown_city"] += 1  # not in the city table: no position, no alert
        return None
    t = int(tx["event_time_us"])
    alert = None
    if state.geo_time_us is not None:
        distance = haversine_km(state.geo_lat, state.geo_lon, coords[0], coords[1])
        speed = implied_speed_kmh(distance, state.geo_time_us, t, rules.geo_min_delta_us)
        if speed > rules.geo_max_speed_kmh:
            alert = make_alert(tx, GEO_IMPOSSIBLE, speed, rules.geo_max_speed_kmh)
    # Monotone position: only a payment at or after the current position time moves it
    # (a late event never does). An alerted payment moves it only if the configuration
    # says so (geo_impossible.update_position_on_alert, see config/fraud_rules.yaml).
    later = state.geo_time_us is None or t >= state.geo_time_us
    if later and (alert is None or rules.geo_update_position_on_alert):
        state.geo_lat, state.geo_lon, state.geo_time_us = coords[0], coords[1], t
    return alert


def process_card(
    state: CardState | Iterable[Any] | None,
    ordered_tx: Iterable[Mapping[str, Any]],
    rules: FraudRules,
    stats: Counter | None = None,
) -> tuple[list[Alert], CardState]:
    """Apply the three rules to the new transactions of ONE card.

    state       previous CardState (or its to_row() tuple, or None for a new card);
                never modified: a new state is returned.
    ordered_tx  the card's transactions of this call (any order: sorted here by
                (kafka_partition, kafka_offset), the canonical order).
    stats       optional Counter, incremented with processed, duplicates_ignored,
                geo_unknown_city and alerts_<RULE>.
    Returns (alerts in canonical order, one per rule triggered, new state).
    """
    stats = stats if stats is not None else Counter()
    current = state.copy() if isinstance(state, CardState) else CardState.from_row(state)
    alerts: list[Alert] = []
    for tx in sorted(ordered_tx, key=lambda t: (int(t["kafka_partition"]), int(t["kafka_offset"]))):
        transaction_id = tx["transaction_id"]
        if transaction_id in current.recent_ids:
            stats["duplicates_ignored"] += 1  # same transaction sent again: first one wins
            continue
        current.recent_ids.append(transaction_id)
        if len(current.recent_ids) > rules.recent_transaction_ids:
            del current.recent_ids[: len(current.recent_ids) - rules.recent_transaction_ids]
        stats["processed"] += 1
        for alert in (_velocity(current, tx, rules), _amount_outlier(current, tx, rules),
                      _geo(current, tx, rules, stats)):
            if alert is not None:
                alerts.append(alert)
                stats[f"alerts_{alert.rule}"] += 1
    return alerts, current
