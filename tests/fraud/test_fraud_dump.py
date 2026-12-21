"""Extraction of the alerts of a run (payflow.fraud.dump_alerts), on the host, no Kafka.

The Kafka read itself (snapshot of the end offsets, consume up to them) needs a broker
and is exercised by .\\pf.ps1 fraud-dump; here: decoding of the real contract, every
kind of decode error, the counts of one extraction and the no-overwrite rule.
"""

from __future__ import annotations

import io
import json
import struct
from datetime import datetime, timezone
from pathlib import Path

import fastavro
import pytest

from payflow.fraud import dump_alerts as dump
from payflow.fraud.alert import ALERT_FIELDS, GEO_IMPOSSIBLE, VELOCITY, Alert, alert_id, to_record

SCHEMA_TEXT = (Path(__file__).resolve().parents[2] / "schemas" / "fraud_alert_v1.avsc").read_text(encoding="utf-8")
SCHEMA_ID = 3
RUN_ID = "replay-20261220T221417Z"
TOKEN = "ab" * 32
T0 = 1_797_465_600_123_456  # microseconds that are not a whole millisecond


def record(tx: str = "tx-1", rule: str = VELOCITY, run_id: str = RUN_ID) -> dict:
    alert = Alert(alert_id=alert_id(tx, rule), transaction_id=tx, card_token=TOKEN, customer_id="C000001",
                  rule=rule, metric_value=5.0, threshold=5.0, event_time_us=T0, source_kafka_timestamp_us=T0 + 7,
                  source_partition=2, source_offset=41)
    return to_record(alert, run_id=run_id, detected_at_us=T0 + 999, engine_version="1.0.0")


def framed(rec: dict, schema_id: int = SCHEMA_ID, magic: int = 0, tail: bytes = b"") -> bytes:
    """Confluent framing + Avro body written with the REAL schema (logical types on)."""
    body = io.BytesIO()
    fastavro.schemaless_writer(body, fastavro.parse_schema(json.loads(SCHEMA_TEXT)), rec)
    return bytes([magic]) + struct.pack(">I", schema_id) + body.getvalue() + tail


@pytest.fixture(scope="module")
def schemas():
    parsed = fastavro.parse_schema(dump.without_time_logical_types(json.loads(SCHEMA_TEXT)))
    return {SCHEMA_ID: parsed}.get


def test_decoding_keeps_exact_microseconds_and_the_contract_order(schemas):
    schema_id, decoded = dump.decode_alert(framed(record()), schemas)
    assert schema_id == SCHEMA_ID
    assert tuple(decoded) == ALERT_FIELDS
    assert decoded == record()  # timestamps are the longs of the wire, not datetimes
    assert decoded["event_time"] == T0 and isinstance(decoded["detected_at"], int)


def test_time_logical_types_are_removed_and_nothing_else():
    schema = json.loads(SCHEMA_TEXT)
    stripped = dump.without_time_logical_types(schema)
    assert "timestamp-micros" in SCHEMA_TEXT and "timestamp-micros" not in json.dumps(stripped)
    assert [f["name"] for f in stripped["fields"]] == list(ALERT_FIELDS)
    assert schema == json.loads(SCHEMA_TEXT)  # the input is not modified


@pytest.mark.parametrize("value, kind", [
    (None, "framing"),
    (b"\x00\x00\x00", "framing"),                    # shorter than the 5-byte header
    (b"\x01" + b"\x00" * 30, "framing"),             # magic byte 1
])
def test_framing_errors(schemas, value, kind):
    with pytest.raises(dump.DecodeError) as caught:
        dump.decode_alert(value, schemas)
    assert caught.value.kind == kind


def test_unknown_schema_id_truncated_body_and_trailing_bytes(schemas):
    with pytest.raises(dump.DecodeError) as caught:
        dump.decode_alert(framed(record(), schema_id=1), schemas)  # id of transactions-value, not an alert
    assert caught.value.kind == "unknown_schema_id"
    with pytest.raises(dump.DecodeError) as caught:
        dump.decode_alert(framed(record())[:-6], schemas)
    assert caught.value.kind == "avro"
    with pytest.raises(dump.DecodeError) as caught:
        dump.decode_alert(framed(record(), tail=b"\x00\x00"), schemas)
    assert caught.value.kind == "avro" and "trailing" in str(caught.value)


def test_extraction_counts_run_other_run_duplicates_and_errors(schemas):
    ex = dump.Extraction(run_id=RUN_ID, partitions={0: (0, 3), 1: (0, 2), 2: (0, 0)})
    ex.add(0, 0, TOKEN.encode(), framed(record("tx-1")), schemas)
    ex.add(0, 1, TOKEN.encode(), framed(record("tx-1")), schemas)                 # at-least-once copy
    ex.add(0, 2, b"other-key", framed(record("tx-2", GEO_IMPOSSIBLE)), schemas)   # key is not the card_token
    ex.add(1, 0, TOKEN.encode(), framed(record("tx-3", run_id="replay-20261219T000000Z")), schemas)
    ex.add(1, 1, TOKEN.encode(), b"\x00\x00\x00\x00\x03garbage", schemas)
    assert ex.messages_read == 5 == ex.expected_messages
    assert len(ex.run_lines) == 3 and ex.duplicates == 1
    assert dict(ex.other_runs) == {"replay-20261219T000000Z": 1}
    assert dict(ex.decode_errors) == {"avro": 1} and ex.key_mismatch == 1
    assert not ex.clean  # a decode error makes the extraction incomplete (exit code 1)
    assert ex.run_lines[0]["_kafka_partition"] == 0 and ex.run_lines[1]["_kafka_offset"] == 1
    text = "\n".join(ex.summary_lines())
    assert "messages read     : 5" in text and "duplicate alert_id: 1" in text and text.isascii()


def test_clean_extraction_and_meta(schemas):
    ex = dump.Extraction(run_id=RUN_ID, partitions={0: (0, 1)})
    ex.add(0, 0, TOKEN.encode(), framed(record()), schemas)
    assert ex.clean
    meta = ex.meta("f" * 64, datetime(2026, 12, 20, tzinfo=timezone.utc))
    assert meta["messages_read"] == meta["messages_expected"] == meta["alerts_of_the_run"] == 1
    assert meta["snapshot_offsets"] == {"0": {"start": 0, "end": 1}} and meta["decode_errors"]["avro"] == 0


def test_jsonl_is_ascii_one_object_per_line_and_never_overwritten(tmp_path):
    lines = [{**record(), "_kafka_partition": 0, "_kafka_offset": 0}, {**record("tx-2"), "city": "F\u00e8s"}]
    text = dump.to_jsonl(lines)
    assert text.isascii() and text.count("\n") == 2
    assert [json.loads(line) for line in text.splitlines()] == lines
    target = tmp_path / "alerts.jsonl"
    dump.write_new(target, text, force=False)
    with pytest.raises(FileExistsError):
        dump.write_new(target, "other", force=False)
    assert target.read_text(encoding="utf-8") == text
    dump.write_new(target, "replaced\n", force=True)
    assert target.read_text(encoding="utf-8") == "replaced\n"


def test_main_refuses_a_bad_run_id_and_an_existing_extraction_before_any_connection(tmp_path, capsys):
    assert dump.main(["--run-id", "replay-today"]) == 2
    (tmp_path / f"alerts_{RUN_ID}.jsonl").write_text("kept\n", encoding="utf-8")
    assert dump.main(["--run-id", RUN_ID, "--output-dir", str(tmp_path)]) == 2
    assert (tmp_path / f"alerts_{RUN_ID}.jsonl").read_text(encoding="utf-8") == "kept\n"
    assert "already exists" in capsys.readouterr().out


def test_paths_of_an_extraction(tmp_path):
    assert dump.alerts_path(RUN_ID, tmp_path) == tmp_path / f"alerts_{RUN_ID}.jsonl"
    assert dump.meta_path(RUN_ID, tmp_path) == tmp_path / f"alerts_{RUN_ID}.meta.json"
