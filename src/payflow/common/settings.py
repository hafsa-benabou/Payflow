"""Settings of the Spark jobs: connections, lake paths, Silver rules.

Connections come from the PAYFLOW_* environment variables set by the "spark"
service of docker-compose.yml (the defaults below match them).
Nothing here imports pyspark, so the module can be used by the host tests.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Connections (inside the Docker network)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.environ.get("PAYFLOW_KAFKA_BOOTSTRAP", "kafka:29092")
SCHEMA_REGISTRY_URL = os.environ.get("PAYFLOW_SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/")
TOPIC = "transactions"
VALUE_SUBJECT = f"{TOPIC}-value"
# Upper bound of Kafka offsets read per micro-batch: bounds the memory of one batch.
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("PAYFLOW_MAX_OFFSETS_PER_TRIGGER", "10000"))

# ---------------------------------------------------------------------------
# Data contract
# ---------------------------------------------------------------------------
# Name of the card number in the Avro schema (schemas/transaction_v1.avsc). It is
# read in memory to compute pan_masked and pan_token, and NEVER written.
PAN_FIELD = "card_pan"
# Column names that must never exist in a lake table (checked before every write
# of Bronze and again by verify_no_pan).
FORBIDDEN_COLUMNS = frozenset({"pan", "card_pan", "card_number", "value", "payload"})

# ---------------------------------------------------------------------------
# Lake (MinIO through S3A)
# ---------------------------------------------------------------------------
BRONZE_TRANSACTIONS = "s3a://bronze/transactions"
BRONZE_CHECKPOINT = "s3a://bronze/_checkpoints/transactions"
SILVER_TRANSACTIONS = "s3a://silver/transactions"
SILVER_REJECTED = "s3a://silver/transactions_rejected"
GOLD_DAILY_KPIS = "s3a://gold/daily_kpis"
GOLD_MERCHANT_DAILY = "s3a://gold/merchant_daily"
GOLD_COUNTRY_DAILY = "s3a://gold/country_daily"

# The 6 Delta tables of step 3, in pipeline order.
TABLES: dict[str, str] = {
    "bronze.transactions": BRONZE_TRANSACTIONS,
    "silver.transactions": SILVER_TRANSACTIONS,
    "silver.transactions_rejected": SILVER_REJECTED,
    "gold.daily_kpis": GOLD_DAILY_KPIS,
    "gold.merchant_daily": GOLD_MERCHANT_DAILY,
    "gold.country_daily": GOLD_COUNTRY_DAILY,
}

# ---------------------------------------------------------------------------
# Files mounted in the container
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parents[3]  # src/payflow/common -> repository root
CONFIG_DIR = Path(os.environ.get("PAYFLOW_CONFIG_DIR", _REPO_ROOT / "config"))
PROOFS_DIR = Path(os.environ.get("PAYFLOW_PROOFS_DIR", _REPO_ROOT / "docs" / "preuves"))
SILVER_RULES_FILE = CONFIG_DIR / "silver_rules.yaml"


# ---------------------------------------------------------------------------
# Silver rules (config/silver_rules.yaml)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class SilverRules:
    future_tolerance_minutes: int
    late_threshold_minutes: int
    allowed_values: dict[str, tuple[str, ...]]


REQUIRED_LISTS = ("currency", "country", "channel", "status")


def load_silver_rules(path: Path | None = None) -> SilverRules:
    """Read and validate config/silver_rules.yaml (fails loudly on a typo)."""
    import yaml  # PyYAML: installed in the Spark image and in requirements-dev.txt

    path = path or SILVER_RULES_FILE
    with open(path, encoding="utf-8") as handle:
        raw: dict[str, Any] = yaml.safe_load(handle)

    def minutes(key: str) -> int:
        value = raw.get(key)
        if not isinstance(value, int) or value <= 0:
            raise ValueError(f"{path}: '{key}' must be a positive integer (minutes), got {value!r}")
        return value

    lists = raw.get("allowed_values") or {}
    missing = [name for name in REQUIRED_LISTS if not lists.get(name)]
    if missing:
        raise ValueError(f"{path}: allowed_values is missing {missing}")
    return SilverRules(
        future_tolerance_minutes=minutes("future_tolerance_minutes"),
        late_threshold_minutes=minutes("late_threshold_minutes"),
        allowed_values={name: tuple(str(v) for v in lists[name]) for name in REQUIRED_LISTS},
    )
