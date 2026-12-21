"""Fraud rules (config/fraud_rules.yaml): load and validate.

Fails loudly (ValueError naming the file and the key) on a missing key, a typo or an
impossible value, like settings.load_silver_rules: the engine never starts with a
half-understood configuration. No pyspark import (host tests, Spark, quality).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from payflow.common.settings import CONFIG_DIR, SilverRules, load_silver_rules

FRAUD_RULES_FILE = CONFIG_DIR / "fraud_rules.yaml"


@dataclass(frozen=True)
class FraudRules:
    engine_version: str
    velocity_min_count: int
    velocity_window_seconds: int
    outlier_min_history: int
    outlier_z_threshold: float
    geo_max_speed_kmh: float
    geo_min_delta_seconds: int
    geo_channels: tuple[str, ...]
    geo_update_position_on_alert: bool
    recent_transaction_ids: int
    # Decimal: amount_mad = float(amount * rate), the product is exact before the
    # single conversion to float used by the statistic.
    fx_to_mad: dict[str, Decimal]
    cities: dict[str, tuple[float, float]]  # name -> (latitude, longitude)

    @property
    def velocity_window_us(self) -> int:
        return self.velocity_window_seconds * 1_000_000

    @property
    def geo_min_delta_us(self) -> int:
        return self.geo_min_delta_seconds * 1_000_000


def load_fraud_rules(path: Path | None = None, silver_rules: SilverRules | None = None) -> FraudRules:
    """Read and validate config/fraud_rules.yaml.

    The closed lists of config/silver_rules.yaml (read when silver_rules is None) are
    the reference for the cross checks: every allowed currency needs an FX rate, and
    the geo channels must be allowed channels. The engine only sees Silver-valid
    transactions, so these two checks cover every input it can receive.
    """
    import yaml  # PyYAML: in both images and in requirements-dev.txt

    path = path or FRAUD_RULES_FILE
    with open(path, encoding="utf-8") as handle:
        raw: dict[str, Any] = yaml.safe_load(handle) or {}
    silver = silver_rules or load_silver_rules()

    def block(name: str) -> dict[str, Any]:
        value = raw.get(name)
        if not isinstance(value, dict):
            raise ValueError(f"{path}: section '{name}' is missing")
        return value

    def integer(section: str, key: str) -> int:
        value = block(section).get(key)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{path}: '{section}.{key}' must be a positive integer, got {value!r}")
        return value

    def positive(section: str, key: str) -> float:
        value = block(section).get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"{path}: '{section}.{key}' must be a positive number, got {value!r}")
        return float(value)

    version = raw.get("engine_version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError(f"{path}: 'engine_version' must be a non-empty string, got {version!r}")

    channels = block("geo_impossible").get("channels")
    if not isinstance(channels, list) or not channels or not all(isinstance(c, str) for c in channels):
        raise ValueError(f"{path}: 'geo_impossible.channels' must be a non-empty list, got {channels!r}")
    unknown_channels = sorted(set(channels) - set(silver.allowed_values["channel"]))
    if unknown_channels:
        raise ValueError(f"{path}: geo_impossible.channels {unknown_channels} are not allowed channels")

    update_on_alert = block("geo_impossible").get("update_position_on_alert")
    if not isinstance(update_on_alert, bool):
        raise ValueError(f"{path}: 'geo_impossible.update_position_on_alert' must be true or false, "
                         f"got {update_on_alert!r}")

    fx_raw = raw.get("fx_to_mad")
    if not isinstance(fx_raw, dict) or not fx_raw:
        raise ValueError(f"{path}: section 'fx_to_mad' is missing")
    fx: dict[str, Decimal] = {}
    for currency, rate in fx_raw.items():
        try:
            if isinstance(rate, bool):
                raise InvalidOperation
            value = Decimal(str(rate))  # str(): 10.8 -> Decimal('10.8'), never the binary float
        except InvalidOperation:
            raise ValueError(f"{path}: fx_to_mad.{currency} must be a number, got {rate!r}") from None
        if not value.is_finite() or value <= 0:
            raise ValueError(f"{path}: fx_to_mad.{currency} must be positive, got {rate!r}")
        fx[str(currency)] = value
    missing_fx = sorted(set(silver.allowed_values["currency"]) - set(fx))
    if missing_fx:
        raise ValueError(f"{path}: fx_to_mad has no rate for the allowed currencies {missing_fx}")

    cities_raw = raw.get("cities")
    if not isinstance(cities_raw, dict) or not cities_raw:
        raise ValueError(f"{path}: section 'cities' is missing")
    cities: dict[str, tuple[float, float]] = {}
    for name, coords in cities_raw.items():
        if (not isinstance(coords, list) or len(coords) != 2
                or not all(isinstance(c, (int, float)) and not isinstance(c, bool) for c in coords)):
            raise ValueError(f"{path}: cities.{name} must be [latitude, longitude], got {coords!r}")
        lat, lon = float(coords[0]), float(coords[1])
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            raise ValueError(f"{path}: cities.{name} is out of range: {coords!r}")
        cities[str(name)] = (lat, lon)

    return FraudRules(
        engine_version=version.strip(),
        velocity_min_count=integer("velocity", "min_count"),
        velocity_window_seconds=integer("velocity", "window_seconds"),
        outlier_min_history=integer("amount_outlier", "min_history"),
        outlier_z_threshold=positive("amount_outlier", "z_threshold"),
        geo_max_speed_kmh=positive("geo_impossible", "max_speed_kmh"),
        geo_min_delta_seconds=integer("geo_impossible", "min_delta_seconds"),
        geo_channels=tuple(channels),
        geo_update_position_on_alert=update_on_alert,
        recent_transaction_ids=integer("dedup", "recent_transaction_ids"),
        fx_to_mad=fx,
        cities=cities,
    )
