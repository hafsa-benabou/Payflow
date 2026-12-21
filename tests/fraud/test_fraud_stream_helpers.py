"""Pure helpers of the streaming job (jobs/fraud_stream.py), on the host (no Spark).

The Spark part (decoding, classification, applyInPandasWithState, Confluent encoding)
is tested in the container: tests/spark/test_fraud_stream_spark.py.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from payflow.fraud.alert import ALERT_FIELDS, RULES, Alert
from payflow.fraud.rules import TX_FIELDS
from payflow.jobs import fraud_stream as job

ALERT_SCHEMA = (Path(__file__).resolve().parents[2] / "schemas" / "fraud_alert_v1.avsc").read_text(encoding="utf-8")


def test_job_settings_of_the_brief():
    assert job.JOB_CONF["spark.sql.shuffle.partitions"] == "3"
    assert job.JOB_CONF["spark.ui.enabled"] == "false"
    assert job.JOB_CONF["spark.sql.execution.arrow.maxRecordsPerBatch"] == "2000"
    assert job.JOB_CONF["spark.sql.streaming.stateStore.providerClass"].endswith("HDFSBackedStateStoreProvider")
    assert (job.ALERT_TOPIC, job.ALERT_SUBJECT, job.LIVE_TRIGGER) == ("fraud-alerts", "fraud-alerts-value", "5 seconds")


def test_confluent_header():
    assert job.confluent_header_hex(3) == "0000000003"
    assert bytes.fromhex(job.confluent_header_hex(2**31 - 1)) == b"\x00\x7f\xff\xff\xff"
    for bad in (-1, 2**31):
        with pytest.raises(ValueError):
            job.confluent_header_hex(bad)


def test_run_ids_and_checkpoints():
    run_id = job.new_run_id("replay", datetime(2026, 12, 20, 21, 5, 9, tzinfo=timezone.utc))
    assert run_id == "replay-20261220T210509Z"
    assert job.checkpoint_path("replay", run_id, root="/checkpoints") == "/checkpoints/fraud-replay-20261220T210509Z"
    # live: one checkpoint for every start (resumed), whatever the run id
    assert job.checkpoint_path("live", "live-20261221T080000Z", root="/checkpoints") == "/checkpoints/fraud-live"


@pytest.mark.parametrize("mode, run_id", [
    ("replay", "live-20261220T210509Z"),        # prefix of the other mode
    ("replay", "replay-../../etc"),             # never a path outside the checkpoint root
    ("replay", "replay-20261220"),
    ("batch", "batch-20261220T210509Z"),        # unknown mode
])
def test_bad_run_ids_are_refused(mode, run_id):
    with pytest.raises(ValueError):
        job.checkpoint_path(mode, run_id)


def test_the_contract_file_is_what_the_engine_writes():
    job.check_alert_schema(ALERT_SCHEMA)  # no exception


@pytest.mark.parametrize("change", ["reorder", "optional", "enum"])
def test_another_alert_schema_is_refused(change):
    schema = json.loads(ALERT_SCHEMA)
    if change == "reorder":
        schema["fields"][0], schema["fields"][1] = schema["fields"][1], schema["fields"][0]
    elif change == "optional":
        schema["fields"][-1]["type"] = ["null", "string"]
    else:
        next(f for f in schema["fields"] if f["name"] == "rule")["type"]["symbols"] = ["VELOCITY"]
    with pytest.raises(ValueError):
        job.check_alert_schema(json.dumps(schema))


def test_engine_output_follows_the_alert_and_the_contract():
    # The engine output is the Alert (run-independent) + the detection time; the Avro
    # record adds the two literals run_id and engine_version.
    alert_names = [f.name for f in dataclasses.fields(Alert)]
    assert list(job.ENGINE_COLUMNS) == alert_names + ["detected_at_us"]
    renamed = {"event_time_us": "event_time", "source_kafka_timestamp_us": "source_kafka_timestamp",
               "detected_at_us": "detected_at"}
    assert {renamed.get(c, c) for c in job.ENGINE_COLUMNS} | {"run_id", "engine_version"} == set(ALERT_FIELDS)
    assert TX_FIELDS[2] == "customer_id" and len(TX_FIELDS) == 11  # the selection of engine_input()


def test_alert_row_refuses_a_missing_value():
    alert = Alert(alert_id="a" * 64, transaction_id="tx-1", card_token="b" * 64, customer_id="C000001",
                  rule=RULES[0], metric_value=5.0, threshold=5.0, event_time_us=1, source_kafka_timestamp_us=2,
                  source_partition=0, source_offset=3)
    assert job.alert_row(alert, 4) == ("a" * 64, "tx-1", "b" * 64, "C000001", "VELOCITY", 5.0, 5.0, 1, 2, 0, 3, 4)
    with pytest.raises(ValueError, match="customer_id"):
        job.alert_row(dataclasses.replace(alert, customer_id=None), 4)


def progress(batch_id, rows, poison=0, valid=0, alerts=None, state_rows=0, memory=0):
    alerts = alerts or {}
    return {
        "batchId": batch_id, "numInputRows": rows,
        "observedMetrics": {
            "input": {"messages": rows, "poison": poison, "rejected": rows - poison - valid, "valid": valid},
            # sum() over a batch without alert rows is null
            "alerts": {"alerts": sum(alerts.values()), **{r: alerts.get(r) for r in RULES}},
        },
        "stateOperators": [{"numRowsTotal": state_rows, "memoryUsedBytes": memory}],
    }


def test_run_totals_count_each_batch_once_and_skip_idle_reports():
    totals = job.RunTotals()
    line = totals.add(progress(0, 10, poison=1, valid=8, alerts={"VELOCITY": 2}, state_rows=5, memory=900))
    assert line.startswith("batch 0: 10 messages | poison 1, rejected 1, valid 8 | alerts 2 (VELOCITY 2,")
    assert line.isascii()
    assert totals.add(progress(0, 10, poison=1, valid=8, alerts={"VELOCITY": 2})) is None  # same report again
    assert totals.add(progress(1, 0)) is None                                              # idle report
    totals.add(progress(1, 4, valid=4, alerts={"GEO_IMPOSSIBLE": 1}, state_rows=7, memory=700))
    assert (totals.batches, totals.input_rows) == (2, 14)
    assert totals.metrics["input.valid"] == 12 and totals.metrics["input.poison"] == 1
    assert (totals.metrics["alerts.alerts"], totals.metrics["alerts.VELOCITY"],
            totals.metrics["alerts.GEO_IMPOSSIBLE"], totals.metrics["alerts.AMOUNT_OUTLIER"]) == (3, 2, 1, 0)
    assert (totals.state_rows, totals.state_rows_max, totals.state_memory_bytes, totals.state_memory_max) == (
        7, 7, 700, 900)
