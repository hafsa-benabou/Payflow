"""Parameters of the Great Expectations suites, read from config/silver_rules.yaml.

One source of truth: the lists, the amount bounds, the future tolerance and the
rejection codes are the ones the Silver job applies (payflow.common.settings
reads and validates the file; a missing key raises ValueError naming it).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from payflow.common.settings import SILVER_RULES_FILE, load_silver_rules


@dataclass(frozen=True)
class QualityParams:
    currencies: tuple[str, ...]
    countries: tuple[str, ...]
    channels: tuple[str, ...]
    statuses: tuple[str, ...]
    amount_min_exclusive: float   # GX compares numbers; the exact value stays decimal in the table
    amount_max: float
    future_tolerance_s: int       # same tolerance as the Silver rule EVENT_TIME_IN_FUTURE
    rejection_codes: tuple[str, ...]
    source: str


def load_params(path: Path | None = None) -> QualityParams:
    path = path or SILVER_RULES_FILE
    rules = load_silver_rules(path)
    return QualityParams(
        currencies=rules.allowed_values["currency"],
        countries=rules.allowed_values["country"],
        channels=rules.allowed_values["channel"],
        statuses=rules.allowed_values["status"],
        amount_min_exclusive=float(rules.amount_min_exclusive),
        amount_max=float(rules.quality_amount_max),
        future_tolerance_s=rules.future_tolerance_minutes * 60,
        rejection_codes=rules.rejection_codes,
        source=str(path),
    )
