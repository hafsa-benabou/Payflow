"""`.\\pf.ps1 fraud-fault -RunId <run_id> -ExpectedAlerts <n>`: provoked failure of fraud-eval.

    1. read data/fraud/alerts_<run_id>.jsonl (read-only mount: never modified; its
       sha256 is compared before and after the drill)
    2. write a COPY in /tmp of the container (the container is --rm: the copy goes away
       with it) with two faults:
         - one alert REMOVED: the first GEO_IMPOSSIBLE alert, by alert_id, on a
           transaction labelled no fraud (a false positive: removing it changes no
           recall on detectable, only the parity can see it);
         - the metric_value of another alert CHANGED (+1.0): the first VELOCITY alert by
           alert_id
    3. run the same evaluation (payflow.fraud.evaluate.evaluate) on the copy, with the
       same lake inputs and the same -ExpectedAlerts; no proof is written

Expected: check a_parity fails and names exactly these two alerts (1 missing, 1
different on metric_value only, 0 extra), check e2_job_total fails (one line less than
the job summary: the removed alert), every other blocking check passes.
    exit 1   the evaluation caught both faults and nothing else (drill passed)
    exit 2   anything else (a fault missed, another check failing, original modified)
"""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
from typing import Any

from payflow.fraud import evaluate
from payflow.fraud.alert import GEO_IMPOSSIBLE, RUN_ID_PATTERN, VELOCITY
from payflow.fraud.config import load_fraud_rules
from payflow.fraud.dump_alerts import alerts_path, to_jsonl

DRILL_DIR = Path("/tmp/payflow-fraud-drill")
METRIC_DELTA = 1.0
EXPECTED_FAILED_CHECKS = {"a_parity", "e2_job_total"}


def choose_faults(records: list[dict[str, Any]], labels: dict[str, str | None]) -> tuple[str, str]:
    """(alert_id to remove, alert_id whose metric_value changes), deterministic."""
    by_id = sorted({r["alert_id"]: r for r in records}.values(), key=lambda r: r["alert_id"])
    removable = [r for r in by_id if r["rule"] == GEO_IMPOSSIBLE and labels.get(r["transaction_id"], "?") is None]
    if not removable:
        raise ValueError("no GEO_IMPOSSIBLE false positive to remove in this run")
    removed = removable[0]["alert_id"]
    changeable = [r for r in by_id if r["rule"] == VELOCITY and r["alert_id"] != removed] or \
                 [r for r in by_id if r["alert_id"] != removed]
    if not changeable:
        raise ValueError("no second alert to modify")
    return removed, changeable[0]["alert_id"]


def altered_copy(records: list[dict[str, Any]], removed: str, changed: str) -> list[dict[str, Any]]:
    """The records without the removed alert (every copy) and with metric_value + 1.0 on
    the changed one; the input list and its dicts are not modified."""
    out = []
    for record in records:
        if record["alert_id"] == removed:
            continue
        if record["alert_id"] == changed:
            record = {**record, "metric_value": float(record["metric_value"]) + METRIC_DELTA}
        out.append(record)
    return out


def outcome_is_expected(result: dict[str, Any], removed: str, changed: str) -> tuple[bool, list[str]]:
    failed = {c["name"] for c in result["checks"] if not c["ok"]}
    par = result["parity"]
    problems = []
    if failed != EXPECTED_FAILED_CHECKS:
        problems.append(f"failed checks {sorted(failed)}, expected {sorted(EXPECTED_FAILED_CHECKS)}")
    if [m["alert_id"] for m in par["missing"]] != [removed]:
        problems.append(f"missing {[m['alert_id'] for m in par['missing']]}, expected [{removed}]")
    if par["extra"]:
        problems.append(f"{len(par['extra'])} extra alert(s), expected 0")
    if [(d["alert_id"], sorted(d["fields"])) for d in par["different"]] != [(changed, ["metric_value"])]:
        problems.append(f"different {[(d['alert_id'], sorted(d['fields'])) for d in par['different']]}, "
                        f"expected [({changed}, ['metric_value'])]")
    return not problems, problems


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m payflow.fraud.fault_drill", description=__doc__.split("\n\n")[0])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected-alerts", type=int, required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    print("PayFlow - etape 5 - panne provoquee sur une copie locale du fichier d'alertes", flush=True)
    if not RUN_ID_PATTERN.match(args.run_id):
        print(f"[ERROR] invalid run id {args.run_id!r}")
        return 2
    original = alerts_path(args.run_id)
    try:
        before = hashlib.sha256(original.read_bytes()).hexdigest()
        records = evaluate.read_alerts(original)
    except (OSError, evaluate.AlertsFileError) as exc:
        print(f"[ERROR] {exc} (run .\\pf.ps1 fraud-dump -RunId {args.run_id} first)")
        return 2
    rules = load_fraud_rules()
    inputs = evaluate.load_lake_inputs()
    try:
        removed, changed = choose_faults(records, inputs.labels)
    except ValueError as exc:
        print(f"[ERROR] {exc}")
        return 2
    copy = altered_copy(records, removed, changed)
    DRILL_DIR.mkdir(parents=True, exist_ok=True)
    copy_path = DRILL_DIR / original.name
    copy_path.write_text(to_jsonl(copy), encoding="utf-8", newline="\n")
    old_value = next(r["metric_value"] for r in records if r["alert_id"] == changed)
    print(f"original          : {original} ({len(records)} lines, sha256 {before}) - read only")
    print(f"altered copy      : {copy_path} ({len(copy)} lines, not on the host)")
    print(f"  fault 1, removed : alert {removed} ({GEO_IMPOSSIBLE}, transaction labelled no fraud)")
    print(f"  fault 2, changed : alert {changed} metric_value {old_value} -> {float(old_value) + METRIC_DELTA}")

    copied = evaluate.read_alerts(copy_path)
    result = evaluate.evaluate(copied, inputs, rules, args.run_id, args.expected_alerts)
    for line in evaluate.console_lines(result)[3:]:  # checks onwards (the input lines are above)
        print(line)
    after = hashlib.sha256(original.read_bytes()).hexdigest()
    print(f"original after    : sha256 {after} ({'unchanged' if after == before else 'MODIFIED'})")

    expected, problems = outcome_is_expected(result, removed, changed)
    print(f"expected failures : {sorted(EXPECTED_FAILED_CHECKS)}, parity: missing [{removed[:16]}...], "
          f"different [{changed[:16]}...] on metric_value")
    if expected and after == before:
        print("RESULT: DRILL OK - both faults named by the parity, the job total check also caught the removed "
              "line, nothing else failed: exit code 1 as expected")
        return 1
    for problem in problems + ([] if after == before else ["the original file was modified"]):
        print(f"  unexpected: {problem}")
    print("RESULT: DRILL FAILED - exit code 2")
    return 2


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see payflow.quality.lake_io.exit_process.
    from payflow.quality.lake_io import exit_process

    exit_process(main())
