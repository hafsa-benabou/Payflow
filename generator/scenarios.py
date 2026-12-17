"""Event generation: normal flow, labelled fraud scenarios and data-quality anomalies.

One call to TransactionGenerator.next_event(now_ms) returns ONE event (one Kafka message).
The clock is given by the caller: the producer passes the wall clock, the tests and the
--dry-run mode pass a simulated clock, so 20 000 events take about a second to generate.

Normal flow WITHOUT structural false positives (see _plan_normal). A customer may pay
normally only if:
  - at least MIN_GAP_SECONDS (180 s) have passed since their last payment, and fewer than
    4 payments fall in the last 10 minutes: the velocity rule (>= 5 in 10 min) never fires;
  - the payment place is reachable from the previous one below NORMAL_MAX_SPEED_KMH
    (500 km/h, the threshold of the geo rule): no false geo-impossibility;
  - no fraud scenario is in progress for them (busy_until).
Normal amounts are capped at mean + 3 sigma of the customer profile.

Every event updates the customer's state (last time, last position, recent payments), so
fraud events also constrain what follows: after a GEO_IMPOSSIBLE payment in New York, the
customer pays again at home only once the trip back is plausible.
"""

from __future__ import annotations

import heapq
import random
import uuid
from collections import Counter, deque
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from itertools import accumulate
from typing import Any

from generator import reference_data as ref
from generator.profiles import WORLD_SEED, CustomerPool, Merchant, MerchantDirectory, default_pool_size

HOUR_MS = 3_600_000
MIN_GAP_MS = ref.MIN_GAP_SECONDS * 1000
VELOCITY_WINDOW_MS = ref.VELOCITY_WINDOW_SECONDS * 1000
# Gap between two payments of a VELOCITY burst: 2 to 7 s, so 8 payments span at most 49 s.
VELOCITY_GAP_MS = (2_000, 7_000)
# GEO_IMPOSSIBLE without a recent physical payment to build on: a normal payment first,
# then the impossible one 30 s to 5 min later.
GEO_DELAY_MS = (30_000, 300_000)
# GEO_IMPOSSIBLE built on a recent payment: that payment is at most 50 min old (< 1 h).
GEO_LOOKBACK_MS = 50 * 60_000
MAX_PICK_TRIES = 1000
CENT = Decimal("0.01")

# Each fraud type gets one third of the labelled fraud EVENTS.
FRAUD_EVENT_SHARE = {"VELOCITY": 1 / 3, "AMOUNT_OUTLIER": 1 / 3, "GEO_IMPOSSIBLE": 1 / 3}
# Expected labelled events per scenario, and expected extra events beyond the first one.
_LABELLED_PER_SCENARIO = {"VELOCITY": sum(ref.VELOCITY_BURST_SIZE) / 2, "AMOUNT_OUTLIER": 1.0, "GEO_IMPOSSIBLE": 1.0}
# GEO: sometimes an extra (unlabelled) normal payment is emitted first; assume half the time.
_EXTRA_PER_SCENARIO = {"VELOCITY": sum(ref.VELOCITY_BURST_SIZE) / 2 - 1, "AMOUNT_OUTLIER": 0.0, "GEO_IMPOSSIBLE": 0.5}


class PoolExhaustedError(RuntimeError):
    """No customer is allowed to pay right now (pool too small for the rate)."""


def draw_probabilities(fraud_rate: float, anomaly_rate: float) -> dict[str, float]:
    """Probability of each scenario per draw, so that the share of LABELLED EVENTS matches
    the targets.

    A draw starts a scenario; some scenarios emit several events (a VELOCITY burst emits
    6.5 labelled events on average). With s_k the probability of scenario k per draw, L_k
    its labelled events and X_k its extra events:
        events per draw         E = 1 + sum(s_k * X_k)
        fraud events per draw   c = sum(s_k * L_k)          and we want c / E = fraud_rate
    Choosing s_k = c * share_k / L_k gives c = fraud_rate / (1 - fraud_rate * D) with
    D = sum(share_k * X_k / L_k). Anomalies are one event each: p = anomaly_rate * E.
    """
    if not 0 <= fraud_rate <= 0.2 or not 0 <= anomaly_rate <= 0.2:
        raise ValueError("fraud_rate and anomaly_rate must be between 0 and 0.2")
    d = sum(share * _EXTRA_PER_SCENARIO[k] / _LABELLED_PER_SCENARIO[k] for k, share in FRAUD_EVENT_SHARE.items())
    c = fraud_rate / (1 - fraud_rate * d)
    probabilities = {k: c * share / _LABELLED_PER_SCENARIO[k] for k, share in FRAUD_EVENT_SHARE.items()}
    probabilities["ANOMALY"] = anomaly_rate * (1 + c * d)
    return probabilities


def label_of(record: dict[str, Any]) -> tuple[str, str] | None:
    """("FRAUD", type), ("ANOMALY", type) or None for a normal event."""
    if record.get("fraud_type_injected"):
        return "FRAUD", record["fraud_type_injected"]
    if record.get("anomaly_type_injected"):
        return "ANOMALY", record["anomaly_type_injected"]
    return None


class LabelStats:
    """Counts events per label, for the producer, the dry run and the consumer."""

    def __init__(self) -> None:
        self.events = 0
        self.fraud: Counter[str] = Counter()
        self.anomaly: Counter[str] = Counter()

    def add(self, record: dict[str, Any]) -> None:
        self.events += 1
        label = label_of(record)
        if label is not None:
            (self.fraud if label[0] == "FRAUD" else self.anomaly)[label[1]] += 1

    def _pct(self, count: int) -> str:
        return f"{100.0 * count / self.events:5.2f} %" if self.events else "  n/a"

    def report_lines(self, fraud_target: float | None = None, anomaly_target: float | None = None) -> list[str]:
        lines = []
        for title, counter, types, target in (
            ("fraud events", self.fraud, ref.FRAUD_TYPES, fraud_target),
            ("anomaly events", self.anomaly, ref.ANOMALY_TYPES, anomaly_target),
        ):
            total = sum(counter.values())
            suffix = f" (target {100.0 * target:.2f} %)" if target is not None else ""
            lines.append(f"{title:<18}: {total} / {self.events} = {self._pct(total).strip()}{suffix}")
            for name in types:
                lines.append(f"  {name:<22}{counter[name]:>7}   {self._pct(counter[name])}")
        return lines


@dataclass
class CustomerState:
    """What the generator remembers about a customer who already paid."""

    last_ts: int  # event time (ms) of the most recent payment, in event-time order
    last_lat: float
    last_lon: float
    last_country: str
    current_city: int  # where the customer really is (fraud payments do not move them)
    recent: deque  # event times of recent payments (velocity window)
    busy_until: int = 0  # no normal payment before this time (scenario in progress)
    tx_count: int = 0


@dataclass(frozen=True)
class _Plan:
    city_index: int
    merchant: Merchant
    channel: str


class TransactionGenerator:
    def __init__(
        self,
        seed: int = 42,
        rate: float = 10.0,
        fraud_rate: float = 0.02,
        anomaly_rate: float = 0.03,
        schema_version: str = "v1",
        pool_size: int | None = None,
        world_seed: int = WORLD_SEED,
    ) -> None:
        if schema_version not in ("v1", "v2"):
            raise ValueError(f"unknown schema version: {schema_version}")
        self.seed = seed
        self.fraud_rate = fraud_rate
        self.anomaly_rate = anomaly_rate
        self.schema_version = schema_version
        self.rng = random.Random(seed)
        self.customers = CustomerPool(pool_size or default_pool_size(rate), world_seed)
        self.merchants = MerchantDirectory(world_seed)

        probabilities = draw_probabilities(fraud_rate, anomaly_rate)
        self._draw_table = list(zip(accumulate(probabilities.values()), probabilities.keys()))

        categories = ref.MERCHANT_CATEGORIES
        self._mcc_codes = [c.mcc for c in categories]
        self._mcc_cum = list(accumulate(c.weight for c in categories))
        physical = [c for c in categories if set(c.channels) & set(ref.PHYSICAL_CHANNELS)]
        self._physical_codes = [c.mcc for c in physical]
        self._physical_cum = list(accumulate(c.weight for c in physical))

        self._states: dict[int, CustomerState] = {}
        self._pending: list[tuple] = []  # heap of (due_ms, seq, kind, customer, data)
        self._seq = 0
        self._recent_normals: deque[dict[str, Any]] = deque(maxlen=1000)  # DUPLICATE sources
        self._recent_physical: deque[tuple[int, int]] = deque(maxlen=5000)  # (customer, time)
        self._experienced: list[int] = []  # customers with >= 10 payments

    # ------------------------------------------------------------------ public API
    def next_event(self, now_ms: int) -> dict[str, Any]:
        """Returns the next event; `now_ms` is the current time in ms since the epoch."""
        if self._pending and self._pending[0][0] <= now_ms:
            _, _, kind, index, data = heapq.heappop(self._pending)
            if kind == "VELOCITY":
                city_index, merchant = data
                return self._velocity_event(index, now_ms, city_index, merchant)
            return self._geo_event(index, now_ms)

        u = self.rng.random()
        kind = next((name for threshold, name in self._draw_table if u < threshold), "NORMAL")
        if kind == "VELOCITY":
            return self._velocity(now_ms)
        if kind == "AMOUNT_OUTLIER":
            return self._amount_outlier(now_ms)
        if kind == "GEO_IMPOSSIBLE":
            return self._geo(now_ms)
        if kind == "ANOMALY":
            return self._anomaly(now_ms)
        return self._normal(now_ms)

    def pending_count(self) -> int:
        return len(self._pending)

    def drain(self, now_ms: int) -> list[dict[str, Any]]:
        """Completes the scenarios still in flight (rest of a VELOCITY burst, second payment
        of a GEO_IMPOSSIBLE pair), 1 ms apart, so that a run never stops in the middle of
        a scenario. A cut burst would keep its VELOCITY labels with fewer than 5 events: a
        "fraud" the velocity rule cannot detect, which would bias the recall of step 5."""
        events = []
        while self._pending:
            _, _, kind, index, data = heapq.heappop(self._pending)
            now_ms = max(now_ms, self._states[index].last_ts + 1)
            if kind == "VELOCITY":
                city_index, merchant = data
                events.append(self._velocity_event(index, now_ms, city_index, merchant))
            else:
                events.append(self._geo_event(index, now_ms))
            now_ms += 1
        return events

    def state_of(self, customer_id: str) -> CustomerState | None:
        return self._states.get(self.customers.index_of(customer_id))

    # ------------------------------------------------------------------ customer choice
    def _pick(self, now: int, physical_only: bool = False, preferred: list[int] | None = None) -> tuple[int, _Plan]:
        """A random customer allowed to pay normally now, with the planned payment."""
        if preferred:
            for _ in range(50):
                index = self.rng.choice(preferred)
                plan = self._plan_normal(index, now, physical_only)
                if plan is not None:
                    return index, plan
        for _ in range(MAX_PICK_TRIES):
            index = self.rng.randrange(self.customers.size)
            plan = self._plan_normal(index, now, physical_only)
            if plan is not None:
                return index, plan
        raise PoolExhaustedError(
            f"no customer allowed to pay after {MAX_PICK_TRIES} tries "
            f"(pool of {self.customers.size}): increase --pool-size"
        )

    def _plan_normal(self, index: int, now: int, physical_only: bool = False) -> _Plan | None:
        """Planned normal payment of `index` at `now`, or None if it would look suspicious."""
        state = self._states.get(index)
        if state is None:
            city = self.customers.home_city[index]
        else:
            if now < state.busy_until or now - state.last_ts < MIN_GAP_MS:
                return None
            if self._recent_count(state, now) >= ref.VELOCITY_MIN_COUNT - 1:
                return None
            city = self._next_city(index, state, now)
        merchant, channel = self._choose_merchant(city, physical_only)
        if state is not None:
            speed = ref.speed_kmh(state.last_lat, state.last_lon, state.last_ts, merchant.latitude, merchant.longitude, now)
            if speed >= ref.NORMAL_MAX_SPEED_KMH:
                return None
        return _Plan(city, merchant, channel)

    def _next_city(self, index: int, state: CustomerState, now: int) -> int:
        """Usually the current city; sometimes a trip, if reachable at a plausible speed."""
        current = state.current_city
        if self.rng.random() >= ref.TRAVEL_PROBABILITY:
            return current
        home = self.customers.home_city[index]
        if current != home and self.rng.random() < 0.5:
            destination = home
        else:
            destination = self.rng.randrange(len(ref.CITIES) - 1)
            if destination >= current:
                destination += 1
        city = ref.CITIES[destination]
        hours = (now - state.last_ts) / HOUR_MS
        distance = ref.haversine_km(state.last_lat, state.last_lon, city.latitude, city.longitude)
        return destination if distance <= ref.TRAVEL_SPEED_KMH * hours else current

    def _choose_merchant(self, city: int, physical_only: bool = False) -> tuple[Merchant, str]:
        if physical_only:
            mcc = self.rng.choices(self._physical_codes, cum_weights=self._physical_cum)[0]
        else:
            mcc = self.rng.choices(self._mcc_codes, cum_weights=self._mcc_cum)[0]
        merchant = self.rng.choice(self.merchants.by_city_mcc[(city, mcc)])
        return merchant, self._channel_for(mcc, physical_only)

    def _channel_for(self, mcc: str, physical_only: bool = False) -> str:
        channels = ref.CATEGORY_BY_MCC[mcc].channels
        if physical_only:
            channels = tuple(c for c in channels if c in ref.PHYSICAL_CHANNELS)
        return channels[0] if len(channels) == 1 else self.rng.choice(channels)

    @staticmethod
    def _recent_count(state: CustomerState, now: int) -> int:
        lower = now - VELOCITY_WINDOW_MS
        return sum(1 for t in state.recent if lower < t <= now)

    # ------------------------------------------------------------------ building blocks
    def _normal_amount_mad(self, index: int) -> float:
        """Log-normal amount from the customer profile, capped at mean + 3 sigma."""
        pool = self.customers
        cap = pool.mean[index] + ref.AMOUNT_NORMAL_MAX_SIGMA * pool.std[index]
        for _ in range(5):
            value = self.rng.lognormvariate(pool.mu_ln[index], pool.sigma_ln[index])
            if value <= cap:
                break
        else:
            value = cap
        return max(value, ref.MIN_AMOUNT_MAD)

    @staticmethod
    def _amount_text(amount_mad: float, currency: str) -> str:
        """Amount converted to the local currency, as a string with 2 decimals."""
        local = Decimal(repr(amount_mad / ref.FX_TO_MAD[currency])).quantize(CENT, rounding=ROUND_HALF_UP)
        return str(max(local, CENT))

    def _status(self, approval_rate: float) -> str:
        return "APPROVED" if self.rng.random() < approval_rate else "DECLINED"

    def _build(
        self,
        index: int,
        event_time: int,
        plan: _Plan,
        amount_mad: float,
        approval_rate: float,
        fraud_type: str | None = None,
        anomaly_type: str | None = None,
    ) -> dict[str, Any]:
        city = ref.CITIES[plan.city_index]
        currency = ref.COUNTRY_CURRENCY[city.country]
        record: dict[str, Any] = {
            "transaction_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            "event_time": event_time,
            "card_pan": self.customers.pan(index),
            "customer_id": self.customers.customer_id(index),
            "merchant_id": plan.merchant.merchant_id,
            "mcc": plan.merchant.mcc,
            "channel": plan.channel,
            "city": city.name,
            "country": city.country,
            "latitude": plan.merchant.latitude,
            "longitude": plan.merchant.longitude,
            "amount": self._amount_text(amount_mad, currency),
            "currency": currency,
            "status": self._status(approval_rate),
            "is_fraud_injected": fraud_type is not None,
            "fraud_type_injected": fraud_type,
            "anomaly_type_injected": anomaly_type,
        }
        if self.schema_version == "v2":
            record["device_id"] = self.customers.device_id(index)
        return record

    def _commit(self, index: int, event_time: int, merchant: Merchant, moves_customer: bool = True) -> None:
        """Records a payment in the customer's state."""
        city = ref.CITIES[merchant.city_index]
        state = self._states.get(index)
        if state is None:
            home = self.customers.home_city[index]
            state = CustomerState(
                last_ts=event_time,
                last_lat=merchant.latitude,
                last_lon=merchant.longitude,
                last_country=city.country,
                current_city=merchant.city_index if moves_customer else home,
                recent=deque(maxlen=16),
            )
            self._states[index] = state
        elif event_time >= state.last_ts:
            state.last_ts = event_time
            state.last_lat = merchant.latitude
            state.last_lon = merchant.longitude
            state.last_country = city.country
            if moves_customer:
                state.current_city = merchant.city_index
        state.recent.append(event_time)
        state.tx_count += 1
        if state.tx_count == ref.AMOUNT_HISTORY_MIN:
            self._experienced.append(index)

    def _schedule(self, due_ms: int, kind: str, index: int, data: Any) -> None:
        self._seq += 1
        heapq.heappush(self._pending, (due_ms, self._seq, kind, index, data))

    # ------------------------------------------------------------------ normal flow
    def _normal(self, now: int, physical_only: bool = False) -> dict[str, Any]:
        index, plan = self._pick(now, physical_only)
        return self._emit_normal(index, plan, now)

    def _emit_normal(self, index: int, plan: _Plan, now: int) -> dict[str, Any]:
        record = self._build(index, now, plan, self._normal_amount_mad(index), ref.NORMAL_APPROVAL_RATE)
        self._commit(index, now, plan.merchant)
        self._recent_normals.append(record)
        if plan.channel in ref.PHYSICAL_CHANNELS:
            self._recent_physical.append((index, now))
        return record

    # ------------------------------------------------------------------ fraud scenarios
    def _velocity(self, now: int) -> dict[str, Any]:
        """Card testing: 5 to 8 small online payments at distinct merchants in < 60 s.

        All the events of the burst are labelled. They are online (ECOM) payments, like
        real card testing: the geo rule ignores them, so they only trigger the velocity rule.
        """
        index, plan = self._pick(now)
        size = self.rng.randint(*ref.VELOCITY_BURST_SIZE)
        merchants = self.rng.sample(self.merchants.online_by_city[plan.city_index], size)
        first = self._velocity_event(index, now, plan.city_index, merchants[0])
        due = now
        for merchant in merchants[1:]:
            due += self.rng.randint(*VELOCITY_GAP_MS)
            self._schedule(due, "VELOCITY", index, (plan.city_index, merchant))
        # No normal payment during the burst nor in the following velocity window.
        self._states[index].busy_until = due + VELOCITY_WINDOW_MS + MIN_GAP_MS
        return first

    def _velocity_event(self, index: int, now: int, city_index: int, merchant: Merchant) -> dict[str, Any]:
        plan = _Plan(city_index, merchant, "ECOM")
        amount = max(ref.MIN_AMOUNT_MAD, self.customers.mean[index] * self.rng.uniform(0.05, 0.25))
        record = self._build(index, now, plan, amount, ref.FRAUD_APPROVAL_RATE, fraud_type="VELOCITY")
        self._commit(index, now, merchant)
        return record

    def _amount_outlier(self, now: int) -> dict[str, Any]:
        """One payment of mean + 6 to 10 sigma of the profile, preferably for a customer
        with at least 10 past payments (the amount rule needs this history)."""
        index, plan = self._pick(now, preferred=self._experienced)
        pool = self.customers
        amount = pool.mean[index] + self.rng.uniform(*ref.AMOUNT_OUTLIER_SIGMA) * pool.std[index]
        record = self._build(index, now, plan, amount, ref.FRAUD_APPROVAL_RATE, fraud_type="AMOUNT_OUTLIER")
        self._commit(index, now, plan.merchant)
        return record

    def _geo(self, now: int) -> dict[str, Any]:
        """Two physical payments of one customer in far-apart countries, less than an hour
        apart (implied speed > 900 km/h). Only the second one is labelled."""
        index = self._recent_physical_customer(now)
        if index is not None:
            return self._geo_event(index, now)
        # Nobody paid recently in a shop or at an ATM (start of the run): emit the first,
        # normal payment now and schedule the impossible one a few minutes later.
        index, plan = self._pick(now, physical_only=True)
        first = self._emit_normal(index, plan, now)
        due = now + self.rng.randint(*GEO_DELAY_MS)
        self._schedule(due, "GEO_IMPOSSIBLE", index, None)
        self._states[index].busy_until = due
        return first

    def _recent_physical_customer(self, now: int) -> int | None:
        """A customer whose LAST payment is a recent POS/ATM payment, free of any scenario."""
        candidates = []
        for index, t in reversed(self._recent_physical):
            age = now - t
            if age > GEO_LOOKBACK_MS:
                break
            if age < 1000:
                continue
            state = self._states[index]
            if state.last_ts != t or now < state.busy_until:
                continue
            if self._recent_count(state, now) >= ref.VELOCITY_MIN_COUNT - 1:
                continue
            candidates.append(index)
            if len(candidates) >= 50:
                break
        return self.rng.choice(candidates) if candidates else None

    def _geo_event(self, index: int, now: int) -> dict[str, Any]:
        state = self._states[index]
        far = [
            i for i, city in enumerate(ref.CITIES)
            if city.country != state.last_country
            and ref.haversine_km(state.last_lat, state.last_lon, city.latitude, city.longitude) >= ref.GEO_MIN_DISTANCE_KM
        ]
        city_index = self.rng.choice(far)
        merchant, channel = self._choose_merchant(city_index, physical_only=True)
        plan = _Plan(city_index, merchant, channel)
        record = self._build(index, now, plan, self._normal_amount_mad(index), ref.FRAUD_APPROVAL_RATE,
                             fraud_type="GEO_IMPOSSIBLE")
        # The fraudster is abroad, not the customer: current_city does not change, but the
        # payment becomes the "previous" one for the next payments of this card.
        self._commit(index, now, merchant, moves_customer=False)
        return record

    # ------------------------------------------------------------------ anomalies
    def _anomaly(self, now: int) -> dict[str, Any]:
        kind = self.rng.choice(ref.ANOMALY_TYPES)
        if kind == "DUPLICATE":
            if self._recent_normals:
                # Same transaction sent again (e.g. a retry after a timeout): identical
                # fields, same transaction_id. Only the copy carries the label.
                copy = dict(self.rng.choice(self._recent_normals))
                copy["anomaly_type_injected"] = "DUPLICATE"
                return copy
            kind = "NON_POSITIVE_AMOUNT"  # nothing to duplicate yet (very first events)
        if kind == "LATE_EVENT":
            return self._late_event(now)

        index, plan = self._pick(now)
        amount = self._normal_amount_mad(index)
        if kind == "FUTURE_TIMESTAMP":
            shift = self.rng.randint(ref.FUTURE_SHIFT_HOURS[0] * HOUR_MS, ref.FUTURE_SHIFT_HOURS[1] * HOUR_MS)
            # Not committed: a payment "from the future" says nothing about where the
            # customer is now, and step 4 quarantines it.
            return self._build(index, now + shift, plan, amount, ref.NORMAL_APPROVAL_RATE, anomaly_type=kind)

        record = self._build(index, now, plan, amount, ref.NORMAL_APPROVAL_RATE, anomaly_type=kind)
        if kind == "NON_POSITIVE_AMOUNT":
            record["amount"] = "0.00" if self.rng.random() < 0.25 else "-" + record["amount"]
        elif kind == "INVALID_CURRENCY":
            record["currency"] = self.rng.choice(ref.INVALID_CURRENCY_VALUES)
        elif kind == "INVALID_COUNTRY":
            record["country"] = self.rng.choice(ref.INVALID_COUNTRY_VALUES)
        elif kind == "MISSING_MERCHANT":
            record["merchant_id"] = None
        self._commit(index, now, plan.merchant)
        return record

    def _late_event(self, now: int) -> dict[str, Any]:
        """A VALID payment that arrives 2 to 6 hours late (event_time in the past).

        Preferably for a customer with no payment around that time, so that the late
        payment does not interfere with their history. In very long runs every customer has
        a recent history: any customer allowed to pay is then used.
        """
        event_time = now - self.rng.randint(ref.LATE_SHIFT_HOURS[0] * HOUR_MS, ref.LATE_SHIFT_HOURS[1] * HOUR_MS)
        plan = None
        for _ in range(200):
            index = self.rng.randrange(self.customers.size)
            state = self._states.get(index)
            if state is not None and (now < state.busy_until or state.last_ts > event_time - VELOCITY_WINDOW_MS - MIN_GAP_MS):
                continue
            city = self.customers.home_city[index] if state is None else state.current_city
            merchant, channel = self._choose_merchant(city)
            if state is not None and ref.speed_kmh(state.last_lat, state.last_lon, state.last_ts,
                                                   merchant.latitude, merchant.longitude, event_time) >= ref.NORMAL_MAX_SPEED_KMH:
                continue
            plan = _Plan(city, merchant, channel)
            break
        if plan is None:
            index, plan = self._pick(now)
        record = self._build(index, event_time, plan, self._normal_amount_mad(index), ref.NORMAL_APPROVAL_RATE,
                             anomaly_type="LATE_EVENT")
        self._commit(index, event_time, plan.merchant)
        return record
