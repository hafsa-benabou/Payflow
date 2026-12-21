"""Settings of the PayFlow jobs: connections, lake paths, Silver rules.

Used by the Spark jobs (spark service) and by the quality jobs (quality service,
delta-rs + Great Expectations). Connections come from the PAYFLOW_* environment
variables set by docker-compose.yml (the defaults below match them).
Nothing here imports pyspark, deltalake or great_expectations, so the module can
also be used by the host tests.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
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
# Lake (MinIO through S3A for Spark, through the s3:// scheme for delta-rs)
# ---------------------------------------------------------------------------
BRONZE_TRANSACTIONS = "s3a://bronze/transactions"
BRONZE_CHECKPOINT = "s3a://bronze/_checkpoints/transactions"
SILVER_TRANSACTIONS = "s3a://silver/transactions"
# Step 3 rejections table: no longer written since step 4 (replaced by the two
# quarantine tables), KEPT as it is until its removal is decided.
SILVER_REJECTED = "s3a://silver/transactions_rejected"
# Step 4: every Bronze row that is not a valid Silver transaction lands in exactly
# one of these two tables (conservation law, checked by .\pf.ps1 reconcile).
QUARANTINE_REJECTED = "s3a://quarantine/transactions_rejected"
QUARANTINE_DUPLICATES = "s3a://quarantine/transactions_duplicates"
GOLD_DAILY_KPIS = "s3a://gold/daily_kpis"
GOLD_MERCHANT_DAILY = "s3a://gold/merchant_daily"
GOLD_COUNTRY_DAILY = "s3a://gold/country_daily"

# The Delta tables of the lake, in pipeline order (lake_status, verify_no_pan).
TABLES: dict[str, str] = {
    "bronze.transactions": BRONZE_TRANSACTIONS,
    "silver.transactions": SILVER_TRANSACTIONS,
    "silver.transactions_rejected": SILVER_REJECTED,
    "quarantine.transactions_rejected": QUARANTINE_REJECTED,
    "quarantine.transactions_duplicates": QUARANTINE_DUPLICATES,
    "gold.daily_kpis": GOLD_DAILY_KPIS,
    "gold.merchant_daily": GOLD_MERCHANT_DAILY,
    "gold.country_daily": GOLD_COUNTRY_DAILY,
}

# delta-rs (quality container) talks to MinIO directly, without Hadoop: the URI
# scheme is s3:// (s3a:// is the name of the Hadoop connector only).
S3_ENDPOINT = os.environ.get("PAYFLOW_S3_ENDPOINT", "http://minio:9000")
# MinIO ignores the region, but the S3 signature (SigV4) needs one.
S3_REGION = "us-east-1"


def delta_rs_uri(path: str) -> str:
    """s3a://bucket/table (Spark) -> s3://bucket/table (delta-rs); other paths unchanged."""
    return "s3://" + path[len("s3a://"):] if path.startswith("s3a://") else path


def s3_storage_options() -> dict[str, str]:
    """storage_options of delta-rs for MinIO. The credentials are read from the
    environment of the container (interpolated from .env by docker-compose.yml) at
    call time; they are never printed nor written anywhere."""
    user = os.environ.get("MINIO_ROOT_USER")
    password = os.environ.get("MINIO_ROOT_PASSWORD")
    if not user or not password:
        raise RuntimeError("MINIO_ROOT_USER / MINIO_ROOT_PASSWORD missing: set them in .env "
                           "(environment block of the quality service)")
    return {
        "AWS_ENDPOINT_URL": S3_ENDPOINT,          # internal MinIO endpoint (Docker DNS name)
        "AWS_REGION": S3_REGION,
        "AWS_ACCESS_KEY_ID": user,
        "AWS_SECRET_ACCESS_KEY": password,
        "AWS_ALLOW_HTTP": "true",                 # MinIO is served over plain HTTP inside the network
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",  # path style: http://minio:9000/bucket/key
    }


# ---------------------------------------------------------------------------
# Files mounted in the containers
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parents[3]  # src/payflow/common -> repository root
CONFIG_DIR = Path(os.environ.get("PAYFLOW_CONFIG_DIR", _REPO_ROOT / "config"))
PROOFS_DIR = Path(os.environ.get("PAYFLOW_PROOFS_DIR", _REPO_ROOT / "docs" / "preuves"))
# Full Great Expectations results (regenerated at every run, not versioned).
REPORTS_DIR = Path(os.environ.get("PAYFLOW_REPORTS_DIR", _REPO_ROOT / "reports" / "quality"))
# Step 5: alerts of a streaming run extracted from Kafka by fraud-dump (host), read by
# fraud-eval (quality container, read-only mount). Regenerable, not versioned (data/).
FRAUD_DATA_DIR = Path(os.environ.get("PAYFLOW_FRAUD_DATA_DIR", _REPO_ROOT / "data" / "fraud"))
SILVER_RULES_FILE = CONFIG_DIR / "silver_rules.yaml"


# ---------------------------------------------------------------------------
# Silver rules and quality parameters (config/silver_rules.yaml)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class SilverRules:
    future_tolerance_minutes: int
    late_threshold_minutes: int
    allowed_values: dict[str, tuple[str, ...]]
    amount_min_exclusive: Decimal
    rejection_codes: tuple[str, ...]
    quality_amount_max: Decimal


REQUIRED_LISTS = ("currency", "country", "channel", "status")


def load_silver_rules(path: Path | None = None) -> SilverRules:
    """Read and validate config/silver_rules.yaml. Fails loudly (ValueError naming
    the file and the key) on a missing key, a typo or an impossible value."""
    import yaml  # PyYAML: installed in both images and in requirements-dev.txt

    path = path or SILVER_RULES_FILE
    with open(path, encoding="utf-8") as handle:
        raw: dict[str, Any] = yaml.safe_load(handle) or {}

    def minutes(key: str) -> int:
        value = raw.get(key)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{path}: '{key}' must be a positive integer (minutes), got {value!r}")
        return value

    def number(section: str, key: str) -> Decimal:
        block = raw.get(section)
        if not isinstance(block, dict) or key not in block:
            raise ValueError(f"{path}: '{section}.{key}' is missing")
        value = block[key]
        try:
            if isinstance(value, bool):
                raise InvalidOperation
            return Decimal(str(value))  # str(): 1000000.0 -> Decimal('1000000.0'), never a binary float
        except InvalidOperation:
            raise ValueError(f"{path}: '{section}.{key}' must be a number, got {value!r}") from None

    lists = raw.get("allowed_values") or {}
    missing = [name for name in REQUIRED_LISTS if not lists.get(name)]
    if missing:
        raise ValueError(f"{path}: allowed_values is missing {missing}")

    codes = raw.get("rejection_codes")
    if not isinstance(codes, list) or not codes or not all(isinstance(c, str) and c for c in codes):
        raise ValueError(f"{path}: 'rejection_codes' must be a non-empty list of codes, got {codes!r}")
    if len(set(codes)) != len(codes):
        raise ValueError(f"{path}: 'rejection_codes' contains duplicates")

    amount_min = number("amount", "min_exclusive")
    amount_max = number("quality", "amount_max")
    if amount_max <= amount_min:
        raise ValueError(f"{path}: quality.amount_max ({amount_max}) must be above amount.min_exclusive ({amount_min})")

    return SilverRules(
        future_tolerance_minutes=minutes("future_tolerance_minutes"),
        late_threshold_minutes=minutes("late_threshold_minutes"),
        allowed_values={name: tuple(str(v) for v in lists[name]) for name in REQUIRED_LISTS},
        amount_min_exclusive=amount_min,
        rejection_codes=tuple(codes),
        quality_amount_max=amount_max,
    )
