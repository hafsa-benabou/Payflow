"""Fixtures of the fraud engine tests (host, pure Python: .\\.venv\\Scripts\\python -m pytest -q)."""

from __future__ import annotations

from dataclasses import replace

import pytest

from payflow.fraud.config import load_fraud_rules

T0 = 1_797_465_600_000_000  # 2026-12-17T00:00:00Z in microseconds
SECOND = 1_000_000


@pytest.fixture(scope="session")
def rules():
    """The real configuration (config/fraud_rules.yaml)."""
    return load_fraud_rules()


@pytest.fixture
def rules_with():
    """rules_with(geo_update_position_on_alert=True, ...) -> modified copy."""
    base = load_fraud_rules()
    return lambda **changes: replace(base, **changes)


@pytest.fixture
def make_tx():
    """Transaction factory: make_tx(offset, seconds, amount=..., city=..., ...).

    The offset gives the canonical order, `seconds` the event time after T0. Defaults:
    a POS payment of 100.00 MAD in Casablanca by card "card-a".
    """
    def factory(offset: int, seconds: float, **fields):
        tx = {
            "transaction_id": f"tx-{offset:06d}",
            "card_token": "card-a",
            "customer_id": "C000001",
            "event_time_us": T0 + int(round(seconds * SECOND)),
            "kafka_timestamp_us": T0 + int(round(seconds * SECOND)),
            "kafka_partition": 0,
            "kafka_offset": offset,
            "channel": "POS",
            "city": "Casablanca",
            "amount": "100.00",
            "currency": "MAD",
        }
        tx.update(fields)
        return tx

    return factory
