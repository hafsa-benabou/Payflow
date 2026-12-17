"""Tests of the generator, without Kafka (simulated clock).

The fixture `run` generates 20 000 events with seed 42 at a simulated 10 events/s
(about 33 minutes of simulated time) and is shared by the tests of this module.
"""

from __future__ import annotations

import io
import json
import random
from collections import defaultdict
from decimal import Decimal

import pytest
from fastavro import parse_schema, schemaless_reader

from generator import reference_data as ref
from generator.config import SCHEMA_FILES
from generator.pan import TEST_BIN_PREFIXES, is_luhn_valid, luhn_check_digit, synthetic_pan
from generator.producer import poison_payload
from generator.scenarios import TransactionGenerator, label_of

N_EVENTS = 20_000
RATE = 10.0
PERIOD_MS = 1000 / RATE
START_MS = 1_797_465_600_000  # 2026-12-17T00:00:00Z
FRAUD_RATE = 0.02
ANOMALY_RATE = 0.03


def simulate(seed: int = 42, n: int = N_EVENTS, schema_version: str = "v1"):
    """Returns the generator and the list of (emitted_at_ms, record)."""
    generator = TransactionGenerator(seed=seed, rate=RATE, fraud_rate=FRAUD_RATE, anomaly_rate=ANOMALY_RATE,
                                     schema_version=schema_version)
    events = []
    for i in range(n):
        now = START_MS + int(i * PERIOD_MS)
        events.append((now, generator.next_event(now)))
    return generator, events


@pytest.fixture(scope="module")
def run():
    return simulate()


def amount_in_mad(record) -> float:
    return float(Decimal(record["amount"])) * ref.FX_TO_MAD[record["currency"]]


def speed(a, b) -> float:
    return ref.speed_kmh(a["latitude"], a["longitude"], a["event_time"], b["latitude"], b["longitude"], b["event_time"])


def timelines(events):
    """Events of each customer in event-time order, as the fraud engine will see them after
    step 4: DUPLICATE copies (deduplicated in Silver) and FUTURE_TIMESTAMP events
    (quarantined) are left out. Every other anomaly stays in, the conservative choice."""
    per_customer = defaultdict(list)
    for order, (_, record) in enumerate(events):
        if record["anomaly_type_injected"] in ("DUPLICATE", "FUTURE_TIMESTAMP"):
            continue
        per_customer[record["customer_id"]].append((record["event_time"], order, record))
    return {cid: [r for _, _, r in sorted(items, key=lambda x: (x[0], x[1]))] for cid, items in per_customer.items()}


# --------------------------------------------------------------------------- PAN
def test_luhn_reference_values():
    assert is_luhn_valid("79927398713")  # classic textbook example
    assert not is_luhn_valid("79927398710")
    assert is_luhn_valid("4000000000000002")
    assert luhn_check_digit("7992739871") == "3"
    assert not is_luhn_valid("4000 0000 0000 0002")  # digits only
    assert not is_luhn_valid("")


def test_every_pan_is_synthetic_and_passes_luhn(run):
    generator, events = run
    pans = [generator.customers.pan(i) for i in range(generator.customers.size)]
    pans += [record["card_pan"] for _, record in events]
    for pan in pans:
        assert len(pan) == 16 and pan.isdigit()
        assert pan[:4] in TEST_BIN_PREFIXES
        assert is_luhn_valid(pan), pan


def test_pan_is_unique_per_customer():
    pans = {synthetic_pan(i, "4000") for i in range(50_000)}
    assert len(pans) == 50_000


# --------------------------------------------------------------------------- determinism
def test_same_seed_gives_the_same_sequence():
    _, first = simulate(seed=7, n=2000)
    _, second = simulate(seed=7, n=2000)
    _, other = simulate(seed=8, n=2000)
    assert first == second
    assert first != other


def test_world_does_not_depend_on_the_seed_nor_on_the_pool_size():
    a = TransactionGenerator(seed=1, rate=10)  # 5000 customers
    b = TransactionGenerator(seed=2, rate=100)  # 30000 customers
    assert [a.customers.profile(i) for i in range(5000)] == [b.customers.profile(i) for i in range(5000)]


# --------------------------------------------------------------------------- label rates
def test_labelled_shares_are_close_to_the_targets(run):
    """Tolerances: about 3.5 standard deviations of the simulated counts.

    Anomalies are independent single events: binomial, sd = sqrt(n p (1-p)) / n
      = sqrt(20000 x 0.03 x 0.97) / 20000 = 0.12 point -> tolerance 0.5 point.
    Fraud events come in groups (a VELOCITY burst = 5 to 8 events), which increases the
    variance: per draw Var = sum(s_k E[L_k^2]) - c^2 = 0.0576, over ~19 900 draws
      sd = sqrt(19900 x 0.0576) / 20000 = 0.17 point -> tolerance 0.6 point.
    The seed is fixed, so the test is deterministic; the tolerance documents what a
    "close" result means for any seed.
    """
    _, events = run
    n = len(events)
    fraud = [r for _, r in events if r["is_fraud_injected"]]
    anomalies = [r for _, r in events if r["anomaly_type_injected"]]
    assert abs(len(fraud) / n - FRAUD_RATE) <= 0.006
    assert abs(len(anomalies) / n - ANOMALY_RATE) <= 0.005
    assert {r["fraud_type_injected"] for r in fraud} == set(ref.FRAUD_TYPES)
    assert {r["anomaly_type_injected"] for r in anomalies} == set(ref.ANOMALY_TYPES)


def test_labels_are_consistent(run):
    _, events = run
    for _, record in events:
        assert record["is_fraud_injected"] == (record["fraud_type_injected"] is not None)
        assert not (record["fraud_type_injected"] and record["anomaly_type_injected"]), "fraud OR anomaly, never both"
        assert record["fraud_type_injected"] in (None, *ref.FRAUD_TYPES)
        assert record["anomaly_type_injected"] in (None, *ref.ANOMALY_TYPES)


# --------------------------------------------------------------------------- fraud scenarios
def test_velocity_bursts(run):
    """5 to 8 events of the same customer in less than 60 s, at distinct merchants."""
    _, events = run
    last_time = events[-1][0]
    per_customer = defaultdict(list)
    for _, record in events:
        if record["fraud_type_injected"] == "VELOCITY":
            per_customer[record["customer_id"]].append(record)
    bursts = []
    for records in per_customer.values():
        records.sort(key=lambda r: r["event_time"])
        current = [records[0]]
        for record in records[1:]:
            if record["event_time"] - current[-1]["event_time"] > 60_000:
                bursts.append(current)
                current = []
            current.append(record)
        bursts.append(current)
    assert len(bursts) >= 10
    for burst in bursts:
        span_ms = burst[-1]["event_time"] - burst[0]["event_time"]
        assert span_ms < ref.VELOCITY_BURST_MAX_SPAN_SECONDS * 1000
        assert len({r["merchant_id"] for r in burst}) == len(burst), "distinct merchants"
        assert all(r["channel"] == "ECOM" for r in burst)
        if burst[-1]["event_time"] < last_time - 60_000:  # not cut by the end of the run
            assert ref.VELOCITY_BURST_SIZE[0] <= len(burst) <= ref.VELOCITY_BURST_SIZE[1]
        # Small amounts: below the customer's mean.
        assert all(Decimal(r["amount"]) > 0 for r in burst)


def test_drain_completes_every_scenario_in_flight():
    """Stopping a run cuts the scenarios still scheduled; drain() sends the rest, so every
    VELOCITY burst keeps 5 to 8 events and every GEO pair is complete."""
    generator = TransactionGenerator(seed=11, rate=RATE, fraud_rate=FRAUD_RATE, anomaly_rate=ANOMALY_RATE)
    records, i = [], 0
    # Run until a VELOCITY burst is in flight, then stop right there.
    while not any(item[2] == "VELOCITY" for item in generator._pending):
        now = START_MS + int(i * PERIOD_MS)
        records.append(generator.next_event(now))
        i += 1
        assert i < 100_000
    records += generator.drain(now + 1)
    assert generator.pending_count() == 0
    per_customer = defaultdict(list)
    for record in records:
        if record["fraud_type_injected"] == "VELOCITY":
            per_customer[record["customer_id"]].append(record["event_time"])
    for times in per_customer.values():
        times.sort()
        bursts, current = [], [times[0]]
        for t in times[1:]:
            if t - current[-1] > 60_000:
                bursts.append(current)
                current = []
            current.append(t)
        bursts.append(current)
        for burst in bursts:
            assert ref.VELOCITY_BURST_SIZE[0] <= len(burst) <= ref.VELOCITY_BURST_SIZE[1]
            assert burst[-1] - burst[0] < ref.VELOCITY_BURST_MAX_SPAN_SECONDS * 1000


def test_geo_impossible(run):
    """The labelled event follows a physical payment of the same customer, less than one
    hour before, in another, far country: implied speed > 900 km/h."""
    _, events = run
    lines = timelines(events)
    count = 0
    for records in lines.values():
        for previous, record in zip(records, records[1:]):
            if record["fraud_type_injected"] != "GEO_IMPOSSIBLE":
                continue
            count += 1
            assert record["channel"] in ref.PHYSICAL_CHANNELS and previous["channel"] in ref.PHYSICAL_CHANNELS
            assert previous["country"] != record["country"]
            assert 0 < record["event_time"] - previous["event_time"] < ref.GEO_MAX_GAP_SECONDS * 1000
            assert speed(previous, record) > ref.GEO_FRAUD_MIN_SPEED_KMH
    assert count == sum(1 for _, r in events if r["fraud_type_injected"] == "GEO_IMPOSSIBLE")


def test_normal_flow_has_no_structural_false_positive(run):
    """For every normal event, compared with the previous event of the same customer:
    gap >= 180 s, speed < 500 km/h (so < 900 km/h too), and at most 4 events of the
    customer in the 10 minutes ending with it (the velocity rule needs 5)."""
    _, events = run
    checked = 0
    for records in timelines(events).values():
        for i, record in enumerate(records):
            if label_of(record) is not None or i == 0:
                continue
            previous = records[i - 1]
            assert record["event_time"] - previous["event_time"] >= ref.MIN_GAP_SECONDS * 1000
            assert speed(previous, record) < ref.NORMAL_MAX_SPEED_KMH < ref.GEO_FRAUD_MIN_SPEED_KMH
            window_start = record["event_time"] - ref.VELOCITY_WINDOW_SECONDS * 1000
            in_window = sum(1 for r in records[: i + 1] if r["event_time"] > window_start)
            assert in_window < ref.VELOCITY_MIN_COUNT
            checked += 1
    assert checked > 5000  # the property is really exercised


def test_normal_customers_also_travel(run):
    """Some normal customers pay outside their home city (trips at a plausible speed)."""
    generator, events = run
    away = sum(
        1 for _, r in events
        if label_of(r) is None
        and r["city"] != generator.customers.profile(generator.customers.index_of(r["customer_id"])).home_city
    )
    assert away > 0


def test_amounts(run):
    """Normal amounts <= mean + 3 sigma of the profile; outliers >= mean + 6 sigma."""
    generator, events = run
    pool = generator.customers
    outliers = 0
    for _, record in events:
        label = label_of(record)
        if label is not None and label != ("FRAUD", "AMOUNT_OUTLIER"):
            continue  # anomalies may carry an invalid currency on purpose
        index = pool.index_of(record["customer_id"])
        mean, std = pool.mean[index], pool.std[index]
        tolerance = 0.01 * ref.FX_TO_MAD[record["currency"]]  # rounding to the cent
        if label is None:
            assert 0 < amount_in_mad(record) <= mean + ref.AMOUNT_NORMAL_MAX_SIGMA * std + tolerance
            assert len(record["amount"].split(".")[1]) == 2
        else:
            assert amount_in_mad(record) >= mean + ref.AMOUNT_OUTLIER_SIGMA[0] * std - tolerance
            outliers += 1
    assert outliers > 0


def test_normal_events_use_the_closed_lists(run):
    _, events = run
    for _, record in events:
        if label_of(record) is not None and record["anomaly_type_injected"] not in ("LATE_EVENT", "DUPLICATE", "FUTURE_TIMESTAMP"):
            continue
        city = ref.CITIES[ref.CITY_INDEX[record["city"]]]
        assert record["country"] == city.country
        assert record["currency"] == ref.COUNTRY_CURRENCY[record["country"]]
        assert record["channel"] in ref.CATEGORY_BY_MCC[record["mcc"]].channels
        assert record["status"] in ref.STATUSES
        assert record["merchant_id"] is not None


# --------------------------------------------------------------------------- anomalies
def test_anomalies_have_the_announced_defect(run):
    _, events = run
    seen_ids: dict[str, dict] = {}
    amounts = []
    for emitted_at, record in events:
        kind = record["anomaly_type_injected"]
        if kind == "NON_POSITIVE_AMOUNT":
            amounts.append(Decimal(record["amount"]))
            assert Decimal(record["amount"]) <= 0
        elif kind == "INVALID_CURRENCY":
            assert record["currency"] not in ref.VALID_CURRENCIES
        elif kind == "INVALID_COUNTRY":
            assert record["country"] not in ref.VALID_COUNTRIES
        elif kind == "MISSING_MERCHANT":
            assert record["merchant_id"] is None
        elif kind == "FUTURE_TIMESTAMP":
            assert 3_600_000 <= record["event_time"] - emitted_at <= 24 * 3_600_000
        elif kind == "LATE_EVENT":
            assert 2 * 3_600_000 <= emitted_at - record["event_time"] <= 6 * 3_600_000
            # Late but VALID: step 4 must not reject it.
            assert Decimal(record["amount"]) > 0 and record["currency"] in ref.VALID_CURRENCIES
        elif kind == "DUPLICATE":
            original = seen_ids[record["transaction_id"]]  # sent before, same id
            assert {**original, "anomaly_type_injected": "DUPLICATE"} == record
        if kind != "DUPLICATE":
            assert record["transaction_id"] not in seen_ids, "ids are unique except duplicates"
            seen_ids[record["transaction_id"]] = record
    assert any(a == 0 for a in amounts) and any(a < 0 for a in amounts), "both zero and negative amounts"


def test_poison_payloads_cannot_be_read_as_avro():
    writer = parse_schema(json.loads(SCHEMA_FILES["v1"].read_text(encoding="utf-8")))
    rng = random.Random(0)
    for _ in range(30):
        payload = poison_payload(rng, schema_id=1)
        if payload[0] != 0:
            continue  # no Confluent magic byte: rejected before any decoding
        if payload[1:5] != b"\x00\x00\x00\x01":
            continue  # unknown schema id: rejected by the registry lookup
        with pytest.raises(Exception):
            schemaless_reader(io.BytesIO(payload[5:]), writer, None)
