"""pandas computed columns for the checks that span several columns or tables.

Great Expectations tests one column (or one table) at a time: a rule such as
"event_time <= kafka_timestamp + tolerance" or "DECODE_ERROR in the reasons iff
decode_status = DECODE_ERROR" is first turned into ONE computed column here, then
checked by a single-column expectation (suites.py). Pure functions on pandas
DataFrames: unit-tested in tests/quality without any lake.
"""

from __future__ import annotations

import pandas as pd

DECODE_ERROR = "DECODE_ERROR"
MISSING_IN_BRONZE = "MISSING_IN_BRONZE"
BRONZE_KEY_PARTS = ("kafka_topic", "kafka_partition", "kafka_offset")


def bronze_record_ids(bronze: pd.DataFrame) -> pd.Series:
    """'<topic>-<partition>-<offset>', exactly as Spark's concat_ws('-', ...) builds it."""
    return (bronze["kafka_topic"].astype(str) + "-" + bronze["kafka_partition"].astype("int64").astype(str)
            + "-" + bronze["kafka_offset"].astype("int64").astype(str))


def decode_status_by_key(bronze: pd.DataFrame) -> pd.DataFrame:
    """[bronze_record_id, decode_status] of Bronze (used to check Silver rows)."""
    return pd.DataFrame({"bronze_record_id": bronze_record_ids(bronze), "decode_status": bronze["decode_status"]})


def _reasons(series: pd.Series) -> pd.Series:
    """array<string> column (numpy arrays, lists or None) -> Python lists."""
    return series.map(lambda value: [] if value is None else [str(v) for v in value])


def _split_bronze_key(frame: pd.DataFrame) -> pd.DataFrame:
    """bronze_record_id -> key_topic, key_partition, key_offset (rsplit: the topic may
    contain '-', the partition and the offset never)."""
    parts = frame["bronze_record_id"].astype(str).str.rsplit("-", n=2, expand=True)
    if parts.shape[1] != 3:
        parts = parts.reindex(columns=range(3))
    frame["key_topic"], frame["key_partition"], frame["key_offset"] = parts[0], parts[1], parts[2]
    return frame


def prepare_silver(silver: pd.DataFrame, bronze_status: pd.DataFrame) -> pd.DataFrame:
    """Silver rows + computed columns:
        amount_num      amount as a float (comparison with the YAML bounds only)
        future_delta_s  event_time - kafka_timestamp, in seconds (<= tolerance)
        key_*           the three parts of the composite Bronze key
        decode_status   READ from Bronze for the same key (MISSING_IN_BRONZE if absent)
    """
    frame = silver.copy()
    frame["amount_num"] = pd.to_numeric(frame["amount"].map(lambda v: None if v is None else float(v)), errors="coerce")
    frame["future_delta_s"] = (frame["event_time"] - frame["kafka_timestamp"]).dt.total_seconds()
    frame = _split_bronze_key(frame)
    status = bronze_status.drop_duplicates("bronze_record_id").set_index("bronze_record_id")["decode_status"]
    frame["decode_status"] = frame["bronze_record_id"].map(status).fillna(MISSING_IN_BRONZE).astype(str)
    return frame


def prepare_rejected(rejected: pd.DataFrame) -> pd.DataFrame:
    """Quarantined rejections + computed columns:
        reasons_len        number of rejection reasons (>= 1 expected)
        decode_consistent  'DECODE_ERROR' in the reasons IFF decode_status = 'DECODE_ERROR'
        reasons_text       the reasons joined with ',' (scanned for a clear PAN too)
    """
    frame = rejected.copy()
    reasons = _reasons(frame["rejection_reasons"])
    frame["reasons_len"] = reasons.map(len).astype("int64")
    has_decode_error = reasons.map(lambda r: DECODE_ERROR in r)
    frame["decode_consistent"] = (has_decode_error == (frame["decode_status"] == DECODE_ERROR)).astype(bool)
    frame["reasons_text"] = reasons.map(",".join)
    return frame


def explode_reasons(rejected: pd.DataFrame) -> pd.DataFrame:
    """One row per (bronze_record_id, reason): each reason is checked against the list."""
    reasons = _reasons(rejected["rejection_reasons"])
    exploded = pd.DataFrame({"bronze_record_id": rejected["bronze_record_id"], "reason": reasons}).explode("reason")
    return exploded.dropna(subset=["reason"]).reset_index(drop=True)


def prepare_duplicates(duplicates: pd.DataFrame) -> pd.DataFrame:
    """Quarantined duplicates: no computed column needed (single-column checks)."""
    return duplicates.copy()
