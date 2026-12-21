"""Evaluation of a streaming run (payflow.fraud.evaluate) on hand-made inputs, no lake.

Quality container (.\\pf.ps1 quality-test), where fraud-eval runs. Each scenario starts
from a run whose alerts are exactly the offline replay, then adds ONE fault: the
blocking check concerned must fail and name it, without printing a card value.

Scenario (4 cards, 10 Silver transactions, 2 producer runs):
    A  5 ECOM payments 60 s apart, all labelled VELOCITY -> VELOCITY on the 5th only
    B  POS Casablanca (normal), then POS Paris 570 s later (GEO_IMPOSSIBLE) -> GEO
    C  POS Casablanca in run 0, POS Paris just after the generator restart (run 1),
       no fraud -> GEO false positive, cause inter_run_artifact
    D  one ECOM payment labelled AMOUNT_OUTLIER, no history -> not detectable
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from payflow.fraud import evaluate as ev
from payflow.fraud.alert import ALERT_FIELDS, AMOUNT_OUTLIER, GEO_IMPOSSIBLE, VELOCITY, make_alert, to_record
from payflow.fraud.config import load_fraud_rules
from payflow.fraud.rules import TX_FIELDS

RUN_ID = "replay-20261220T221417Z"
T0 = 1_797_465_600_000_000  # 2026-12-17T00:00:00Z in microseconds
S = 1_000_000
CONTROL_PAN = "4111111111111111"  # public Visa test number, never a real card
TOKENS = {"A": "aa" * 32, "B": "bb" * 32, "C": "cc" * 32, "D": "dd" * 32}


def tx(tid: str, card: str, partition: int, offset: int, seconds: int, channel: str = "ECOM",
       city: str = "Casablanca", amount: str = "100.00") -> dict:
    return {
        "transaction_id": tid, "card_token": TOKENS[card], "customer_id": f"C00000{ord(card) - 64}",
        "event_time_us": T0 + seconds * S - S, "kafka_timestamp_us": T0 + seconds * S,
        "kafka_partition": partition, "kafka_offset": offset, "channel": channel, "city": city,
        "amount": amount, "currency": "MAD",
    }


@pytest.fixture(scope="module")
def rules():
    return load_fraud_rules()


@pytest.fixture
def inputs():
    txs = [tx(f"A{i}", "A", 0, i, 60 * i) for i in range(5)]
    txs += [tx("B1", "B", 1, 0, 30, "POS"), tx("B2", "B", 1, 1, 600, "POS", "Paris")]
    txs += [tx("C1", "C", 2, 0, 500, "POS"), tx("C2", "C", 2, 1, 905, "POS", "Paris")]
    txs += [tx("D1", "D", 2, 2, 300, amount="9000.00")]
    labels = {f"A{i}": VELOCITY for i in range(5)}
    labels.update({"B1": None, "B2": GEO_IMPOSSIBLE, "C1": None, "C2": None, "D1": AMOUNT_OUTLIER})
    bronze = [T0 + 60 * i * S for i in range(11)] + [t["kafka_timestamp_us"] for t in txs]  # run 0: 0..600 s
    return ev.LakeInputs(
        transactions=txs, labels=labels, bronze_kafka_timestamps_us=bronze,
        quarantine={(0, 100): ev.POISON, (0, 101): ev.REJECTED, (1, 50): ev.DUPLICATE},
        counts={"bronze": 13, "poison": 1, "rejected": 1, "duplicates": 1, "silver": 10},
        versions={"silver.transactions": 7},
    )


def streaming_run(inputs, rules) -> list[dict]:
    """The alerts a correct engine writes: the offline replay, as extracted by fraud-dump."""
    alerts, _ = ev.offline_replay(ev.canonical_cards(inputs.transactions), rules)
    return [{**to_record(a, run_id=RUN_ID, detected_at_us=T0 + 3600 * S, engine_version=rules.engine_version),
             "_kafka_partition": a.source_partition, "_kafka_offset": i} for i, a in enumerate(alerts)]


def check(result: dict, name: str) -> dict:
    return next(c for c in result["checks"] if c["name"] == name)


def failed(result: dict) -> set[str]:
    return {c["name"] for c in result["checks"] if not c["ok"]}


def record_of(records: list[dict], tid: str, rule: str) -> dict:
    return next(r for r in records if r["transaction_id"] == tid and r["rule"] == rule)


def test_engine_transaction_is_the_job_input_built_from_a_silver_row():
    row = {"transaction_id": "t-1", "pan_token": TOKENS["A"], "customer_id": "C000001", "event_time": T0,
           "kafka_timestamp": T0 + 5, "channel": "POS", "city": "Rabat", "amount": Decimal("12.50"),
           "currency": "EUR", "is_fraud_injected": False, "fraud_type_injected": None,
           "bronze_record_id": "transactions-2-41"}
    out = ev.engine_transaction(row)
    assert tuple(out) == TX_FIELDS
    assert (out["card_token"], out["kafka_partition"], out["kafka_offset"], out["amount"]) == (TOKENS["A"], 2, 41, "12.50")
    assert ev.label_of(row) is None
    assert ev.label_of({**row, "is_fraud_injected": True, "fraud_type_injected": GEO_IMPOSSIBLE}) == GEO_IMPOSSIBLE


def test_a_clean_run_passes_every_blocking_check(inputs, rules):
    records = streaming_run(inputs, rules)
    assert [(r["transaction_id"], r["rule"]) for r in records] == [("A4", VELOCITY), ("B2", GEO_IMPOSSIBLE),
                                                                  ("C2", GEO_IMPOSSIBLE)]
    result = ev.evaluate(records, inputs, rules, RUN_ID, expected_alerts=3)
    assert result["ok"] and not failed(result), result["checks"]
    rules_m = result["metrics"]["per_rule"]
    assert (rules_m[VELOCITY]["alerted"], rules_m[VELOCITY]["labelled"], rules_m[VELOCITY]["detectable"],
            rules_m[VELOCITY]["detectable_alerted"], rules_m[VELOCITY]["recall_raw"]) == (1, 5, 1, 1, 0.2)
    assert (rules_m[GEO_IMPOSSIBLE]["tp"], rules_m[GEO_IMPOSSIBLE]["fp"], rules_m[GEO_IMPOSSIBLE]["recall_detectable"]) == (1, 1, 1.0)
    overall = result["metrics"]["overall"]
    assert (overall["alerts"], overall["tp"], overall["fp"], overall["labelled"], overall["fn"]) == (3, 2, 1, 7, 5)
    assert result["conservation"]["lines"] == ["13 = 1 + 1 + 11", "11 = 10 + 1"] and result["conservation"]["holds"]
    assert len(result["producer_runs"]) == 2


def test_a_rule_without_detectable_fraud_is_declared_non_evaluable(inputs, rules):
    result = ev.evaluate(streaming_run(inputs, rules), inputs, rules, RUN_ID, expected_alerts=3)
    amount = result["metrics"]["per_rule"][AMOUNT_OUTLIER]
    assert amount["evaluable"] is False and amount["detectable"] == 0
    assert amount["recall_detectable"] is None and amount["precision"] is None  # never 0 nor 1
    assert "AMOUNT_OUTLIER non evaluable (0 detectable)" in check(result, "c_recall")["summary"]
    assert result["amount_outlier"]["not_detectable_reasons"] == {"history_lt_min": 1}


def test_parity_ignores_only_run_id_detected_at_and_engine_version(inputs, rules):
    assert ev.PARITY_FIELDS == tuple(f for f in ALERT_FIELDS if f not in ("run_id", "detected_at", "engine_version"))
    records = [{**r, "run_id": "live-20261221T000000Z", "detected_at": r["detected_at"] + 1, "engine_version": "9.9"}
               for r in streaming_run(inputs, rules)]
    assert check(ev.evaluate(records, inputs, rules, RUN_ID, 3), "a_parity")["ok"]


def test_parity_names_each_missing_extra_and_different_alert(inputs, rules):
    records = streaming_run(inputs, rules)
    velocity = record_of(records, "A4", VELOCITY)
    geo = record_of(records, "B2", GEO_IMPOSSIBLE)
    extra_alert = make_alert(inputs.transactions[3], VELOCITY, 4, 5)  # A3: the engine never alerts it
    altered = [r for r in records if r is not velocity]
    altered = [{**r, "metric_value": r["metric_value"] + 1.0} if r is geo else r for r in altered]
    altered.append(to_record(extra_alert, RUN_ID, T0, rules.engine_version))
    result = ev.evaluate(altered, inputs, rules, RUN_ID, expected_alerts=3)
    par = result["parity"]
    assert [m["alert_id"] for m in par["missing"]] == [velocity["alert_id"]]
    assert [e["alert_id"] for e in par["extra"]] == [extra_alert.alert_id]
    assert [(d["alert_id"], list(d["fields"])) for d in par["different"]] == [(geo["alert_id"], ["metric_value"])]
    assert par["different"][0]["fields"]["metric_value"] == {"streaming": geo["metric_value"] + 1.0,
                                                             "offline": geo["metric_value"]}
    assert "a_parity" in failed(result) and "1 extra, 1 missing, 1 different" in check(result, "a_parity")["summary"]
    assert "VELOCITY 0/1" in check(result, "c_recall")["summary"] and "c_recall" in failed(result)


def test_an_alert_outside_silver_fails_b_and_says_where_it_comes_from(inputs, rules):
    records = streaming_run(inputs, rules)
    geo = record_of(records, "B2", GEO_IMPOSSIBLE)
    outside = [{**geo, "source_partition": 0, "source_offset": 100},    # a poison message
               {**geo, "source_partition": 1, "source_offset": 50},     # the duplicate copy of B2
               {**geo, "transaction_id": "Z9", "source_partition": 2, "source_offset": 99}]
    result = ev.evaluate(records + outside, inputs, rules, RUN_ID, expected_alerts=6)
    b = check(result, "b_in_silver")
    assert not b["ok"] and b["summary"] == "3/6 alerts on a Silver row"
    assert [s["where"] for s in b["sample"]] == ["poison", "duplicate", "unknown"]


def test_a_clear_pan_in_a_text_value_fails_d_and_is_never_printed(inputs, rules):
    records = streaming_run(inputs, rules)
    records[0] = {**records[0], "customer_id": f"card {CONTROL_PAN}"}
    records[1] = {**records[1], "card_token": "not-a-token"}
    result = ev.evaluate(records, inputs, rules, RUN_ID, expected_alerts=3)
    d = check(result, "d_no_pan")
    assert not d["ok"]
    assert [(p["line"], p["field"]) for p in d["sample"]] == [(1, "customer_id"), (2, "card_token")]
    everything = json.dumps(result, ensure_ascii=True) + "\n".join(ev.console_lines(result))
    assert CONTROL_PAN not in everything and "not-a-token" not in everything
    assert "<hidden: 13-19 digit run>" in json.dumps(result["parity"])


def test_a_duplicate_alert_id_fails_e1_and_a_wrong_total_fails_e2(inputs, rules):
    records = streaming_run(inputs, rules)
    copied = records + [dict(records[0])]  # at-least-once: the same alert written twice
    result = ev.evaluate(copied, inputs, rules, RUN_ID, expected_alerts=3)
    assert failed(result) == {"e1_unique_ids", "e2_job_total"}  # an identical copy keeps the parity
    assert check(result, "e1_unique_ids")["summary"].startswith("1 duplicate")
    assert check(result, "e1_unique_ids")["sample"] == (records[0]["alert_id"],)
    assert check(result, "e2_job_total")["summary"] == "4 alerts in the file, 3 in the job summary"
    assert failed(ev.evaluate(copied, inputs, rules, RUN_ID, expected_alerts=4)) == {"e1_unique_ids"}


def test_off_type_alerts_get_their_run_and_cause(inputs, rules):
    result = ev.evaluate(streaming_run(inputs, rules), inputs, rules, RUN_ID, expected_alerts=3)
    [entry] = result["unexpected_alerts"]
    assert (entry["transaction_id"], entry["rule"], entry["label"], entry["run"]) == ("C2", GEO_IMPOSSIBLE, None, 1)
    assert entry["cause"] == "inter_run_artifact" and entry["card_token_prefix"] == TOKENS["C"][:12]
    ctx = entry["context"]
    assert (ctx["from_city"], ctx["to_city"], ctx["position_run"], ctx["delta_s"]) == ("Casablanca", "Paris", 0, 405.0)
    assert result["unexpected_summary"][GEO_IMPOSSIBLE] == {"inter_run_artifact": 1}


def test_producer_runs_and_a_truncated_velocity_episode(rules):
    runs = ev.producer_runs([T0, T0 + 100 * S, T0 + 221 * S, T0 + 230 * S, T0 + 500 * S])
    assert [(r["start_us"] - T0, r["end_us"] - T0, r["messages"]) for r in runs] == [
        (0, 100 * S, 2), (221 * S, 230 * S, 2), (500 * S, 500 * S, 1)]
    assert [ev.run_of(T0 + s * S, runs) for s in (0, 150, 225, 499, 900)] == [0, 0, 1, 1, 2]
    txs = [tx(f"E{i}", "A", 0, i, 60 + 10 * i) for i in range(3)]  # 3 labelled tx, the last 20 s before run 0 ends
    labels = {t["transaction_id"]: VELOCITY for t in txs}
    episodes = ev.velocity_episodes(ev.canonical_cards(txs), labels, set(), set(), runs)
    assert (episodes["episodes"], episodes["detectable"], episodes["not_detectable"]["count"]) == (1, 0, 1)
    assert episodes["not_detectable"]["by_run"] == {"0": 1}
    assert episodes["not_detectable"]["seconds_before_end_of_run"] == [20.0]
    assert episodes["recall_detectable"] is None


def test_alerts_file_lines_must_hold_the_whole_contract(tmp_path, inputs, rules):
    path = tmp_path / "alerts.jsonl"
    records = streaming_run(inputs, rules)
    path.write_text("".join(json.dumps(r) + "\n" for r in records) + "\n", encoding="utf-8")
    assert ev.read_alerts(path) == records  # blank lines are skipped
    incomplete = {k: v for k, v in records[0].items() if k != "threshold"}
    path.write_text(json.dumps(incomplete) + "\n", encoding="utf-8")
    with pytest.raises(ev.AlertsFileError, match="threshold"):
        ev.read_alerts(path)
    path.write_text("[1, 2]\n", encoding="utf-8")
    with pytest.raises(ev.AlertsFileError, match="not a JSON object"):
        ev.read_alerts(path)


def test_markdown_report_states_non_evaluable_and_causes_in_french(inputs, rules):
    result = ev.evaluate(streaming_run(inputs, rules), inputs, rules, RUN_ID, expected_alerts=3)
    context = {"generated_at": "2026-12-20T23:00:00+00:00", "duration_s": 1.0, "peak_rss_mib": 100,
               "command": f".\\pf.ps1 fraud-eval -RunId {RUN_ID} -ExpectedAlerts 3",
               "alerts_file": f"data/fraud/alerts_{RUN_ID}.jsonl", "alerts_sha256": "0" * 64, "dump_meta": None}
    text = ev.render_markdown(result, context)
    assert f"Run `{RUN_ID}`" in text and "## Résultat : OK (6 contrôles bloquants sur 6)" in text
    assert "non évaluable (0 détectable)" in text and "AMOUNT_OUTLIER : non évaluable sur ce jeu" in text
    assert "artefact inter-runs" in text and "13 = 1 + 1 + 11" in text
    assert "None" not in text and "NaN" not in text
