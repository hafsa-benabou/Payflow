"""Hand-made frames of the quality tests, with the types delta-rs gives
(tz-aware timestamps, Decimal amounts, lists of reasons).

Every card number below is a public test number (4111 1111 1111 1111) or a
masked value, never a real card. Imported by name ("import quality_builders"):
pytest puts this folder on sys.path (no __init__.py, default import mode).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pandas as pd

from payflow.quality import frames

CONTROL_PAN = "4111111111111111"
T0 = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
TOKEN = "a1" * 32  # 64 hex characters, like a SHA-256 pan_token
SILVER_TEXT = ("transaction_id", "bronze_record_id", "customer_id", "merchant_id", "pan_masked", "pan_token",
               "currency", "country", "channel", "status", "city")
REJECTED_TEXT = ("bronze_record_id", "kafka_topic", "decode_status", "rejection_stage", "pan_masked", "city")
DUPLICATE_TEXT = ("bronze_record_id", "transaction_id", "duplicate_of", "reason", "pan_masked", "city")


def silver_rows(n: int = 3) -> pd.DataFrame:
    """n valid Silver rows (offsets 1..n of partition 0)."""
    rows = []
    for i in range(1, n + 1):
        ts = T0 + timedelta(minutes=i)
        rows.append({
            "transaction_id": f"00000000-0000-4000-8000-00000000000{i}",
            "bronze_record_id": f"transactions-0-{i}",
            "event_time": ts - timedelta(seconds=2),
            "event_date": date(2026, 12, 18),
            "kafka_timestamp": ts,
            "ingestion_timestamp": ts + timedelta(seconds=30),
            "customer_id": f"C{i:05d}",
            "merchant_id": f"M{i:04d}",
            "pan_masked": "411111******1111",
            "pan_token": TOKEN,
            "amount": Decimal("125.40"),
            "currency": "MAD",
            "country": "MA",
            "channel": "POS",
            "status": "APPROVED",
            "city": "Casablanca",
        })
    frame = pd.DataFrame(rows)
    for column in ("event_time", "kafka_timestamp", "ingestion_timestamp"):
        frame[column] = pd.to_datetime(frame[column], utc=True)
    return frame


def bronze_status_of(silver: pd.DataFrame, status: str = "OK") -> pd.DataFrame:
    """Bronze [bronze_record_id, decode_status] for the keys of a Silver frame."""
    return pd.DataFrame({"bronze_record_id": list(silver["bronze_record_id"]), "decode_status": status})


def prepared_silver(frame: pd.DataFrame, status: str = "OK", bronze: pd.DataFrame | None = None) -> pd.DataFrame:
    return frames.prepare_silver(frame, bronze_status_of(frame, status) if bronze is None else bronze)


def rejected_dicts() -> list[dict]:
    """Two consistent quarantined rejections: a rule failure and a decode error."""
    return [
        {"bronze_record_id": "transactions-0-10", "kafka_topic": "transactions", "kafka_partition": 0,
         "kafka_offset": 10, "decode_status": "OK", "rejection_reasons": ["AMOUNT_NOT_POSITIVE"],
         "rejection_stage": "SILVER_RULES", "pan_masked": "411111******1111", "city": "Rabat"},
        {"bronze_record_id": "transactions-0-11", "kafka_topic": "transactions", "kafka_partition": 0,
         "kafka_offset": 11, "decode_status": "DECODE_ERROR", "rejection_reasons": ["DECODE_ERROR"],
         "rejection_stage": "SILVER_RULES", "pan_masked": None, "city": None},
    ]


def duplicate_dicts() -> list[dict]:
    return [
        {"bronze_record_id": "transactions-0-20", "transaction_id": "00000000-0000-4000-8000-000000000001",
         "duplicate_of": "transactions-0-1", "reason": "DUPLICATE", "pan_masked": "411111******1111",
         "city": "Casablanca"},
    ]
