"""`.\\pf.ps1 fraud-eval -RunId <run_id> -ExpectedAlerts <n>`: evaluation of one run of
the streaming fraud engine against the lake (step 5, phase 6).

Runs in the quality container (delta-rs + pyarrow, no JVM, no Kafka). Every input is
READ only:
    data/fraud/alerts_<run_id>.jsonl   the alerts of the run, extracted from Kafka by
                                       fraud-dump on the host (read-only mount)
    silver/transactions                evaluated transactions and their injected labels
    bronze/transactions                kafka_timestamp only: the producer runs
    quarantine/transactions_*          where an alert outside Silver comes from, counts
    config/fraud_rules.yaml            CURRENT configuration of the offline replay
    docs/preuves/etape5_outlier_simulation.json   recalled for AMOUNT_OUTLIER

Offline replay: rules.process_card once per card on the Silver rows, built with the
same TX_FIELDS as the Spark job (card_token = pan_token, kafka partition and offset
taken from bronze_record_id), in the canonical order. Silver keeps the first copy of
each transaction and the engine ignores the later copies (last N ids of the card):
same input, so the same alerts are expected.

BLOCKING checks (exit code 1 if one of them fails):
    a_parity       streaming = offline replay, alert by alert (alert_id), on every
                   field of the contract but run_id, detected_at and engine_version
    b_in_silver    every alerted (transaction_id, partition, offset) is a Silver row:
                   no alert on a rejected or poison message, nor on a duplicate copy
    c_recall       recall on detectable = 100 % for every rule that has detectable
                   fraud; a rule with none is declared "non evaluable" (no invented figure)
    d_no_pan       alert_id and card_token are exactly 64 hex characters; no other text
                   value contains a run of 13 to 19 digits (the values are never printed)
    e1_unique_ids  no alert_id twice in the file (the Kafka sink is at-least-once)
    e2_job_total   alerts in the file = total of the job summary (-ExpectedAlerts, read
                   on the console of fraud-stream: not persisted, like -PoisonEmitted)
Published, not blocking: per rule and overall alerts / TP / FP / FN / precision /
precision of the right type / raw recall / recall on detectable; VELOCITY per
transaction and per episode; every alert of a rule on a transaction NOT labelled with
that rule, with its producer run and its cause; the AMOUNT_OUTLIER figures of the
simulation; the conservation lines recomputed on the lake.

Proofs (not written with --no-proofs, used by the fault drill):
    docs/preuves/etape5_fraud_metrics.json, etape5_fraud_metrics.md, etape5_parity.json
No card number anywhere: cards appear only as the first characters of their token.
Exit codes: 0 every blocking check OK; 1 at least one failed; 2 no evaluation (bad
argument, missing or unreadable alerts file, file of another run).
"""

from __future__ import annotations

import argparse
import bisect
import hashlib
import json
import re
import time
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from payflow.common import settings
from payflow.fraud.alert import (
    ALERT_FIELDS, AMOUNT_OUTLIER, GEO_IMPOSSIBLE, RULES, RUN_ID_PATTERN, VELOCITY, Alert, to_record,
)
from payflow.fraud.config import FraudRules, load_fraud_rules
from payflow.fraud.dump_alerts import alerts_path, meta_path
from payflow.fraud.geo import haversine_km
from payflow.fraud.metrics import detectable_by_construction, duplicate_count, ratio, rule_metrics
from payflow.fraud.rules import CardState, process_card

US = 1_000_000
RUN_GAP_US = 120 * US      # producer run: no gap > 120 s of kafka_timestamp (step 5 phase 0)
EPISODE_GAP_US = 60 * US   # VELOCITY episode: labelled tx of a card <= 60 s apart (phase 0)
PARITY_EXCLUDED = ("run_id", "detected_at", "engine_version")
PARITY_FIELDS = tuple(name for name in ALERT_FIELDS if name not in PARITY_EXCLUDED)
HEX_FIELDS = ("alert_id", "card_token")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
# Stricter than the GX pattern (NO_CLEAR_PAN_REGEX ignores digits touching letters, for
# hex tokens): here the hex fields are checked apart, so any 13-19 digit run counts.
DIGIT_RUN = re.compile(r"(?<![0-9])[0-9]{13,19}(?![0-9])")
TOKEN_PREFIX = 12
SAMPLE = 20
DECODE_ERROR = "DECODE_ERROR"
POISON, REJECTED, DUPLICATE = "poison", "rejected", "duplicate"
CAUSES = {
    "inter_run_artifact": "artefact inter-runs (relance du générateur)",
    "after_a_fraud": "position posée par une fraude (même run)",
    "true_false_positive": "vrai faux positif (même run)",
    "other_fraud_type": "transaction frauduleuse d'un autre type",
}
SILVER_COLUMNS = (
    "transaction_id", "pan_token", "customer_id", "event_time", "kafka_timestamp", "channel", "city",
    "amount", "currency", "is_fraud_injected", "fraud_type_injected", "bronze_record_id",
)
PROOF_JSON = settings.PROOFS_DIR / "etape5_fraud_metrics.json"
PROOF_MD = settings.PROOFS_DIR / "etape5_fraud_metrics.md"
PARITY_JSON = settings.PROOFS_DIR / "etape5_parity.json"
SIMULATION_PROOF = settings.PROOFS_DIR / "etape5_outlier_simulation.json"


class AlertsFileError(ValueError):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    summary: str
    sample: tuple = ()


@dataclass
class LakeInputs:
    """What the evaluation reads from the lake, already in the engine's form."""

    transactions: list[dict[str, Any]]            # Silver rows as engine input (TX_FIELDS)
    labels: dict[str, str | None]                 # transaction_id -> injected fraud type
    bronze_kafka_timestamps_us: list[int]         # every Bronze message: the producer runs
    quarantine: dict[tuple[int, int], str]        # (partition, offset) -> poison|rejected|duplicate
    counts: dict[str, int]                        # bronze, poison, rejected, duplicates, silver
    versions: dict[str, int] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Silver rows -> engine input
# ---------------------------------------------------------------------------
def split_record_id(record_id: str) -> tuple[int, int]:
    """'<topic>-<partition>-<offset>' -> (partition, offset) (rsplit: the topic may contain '-')."""
    _, partition, offset = record_id.rsplit("-", 2)
    return int(partition), int(offset)


def label_of(row: Mapping[str, Any]) -> str | None:
    return row["fraud_type_injected"] if row["is_fraud_injected"] else None


def engine_transaction(row: Mapping[str, Any]) -> dict[str, Any]:
    """One Silver row (timestamps already in microseconds) as the Spark job gives it to
    process_card: same keys (TX_FIELDS), amount as text like the job's cast to string."""
    partition, offset = split_record_id(row["bronze_record_id"])
    return {
        "transaction_id": row["transaction_id"],
        "card_token": row["pan_token"],
        "customer_id": row["customer_id"],
        "event_time_us": int(row["event_time"]),
        "kafka_timestamp_us": int(row["kafka_timestamp"]),
        "kafka_partition": partition,
        "kafka_offset": offset,
        "channel": row["channel"],
        "city": row["city"],
        "amount": str(row["amount"]),
        "currency": row["currency"],
    }


def canonical_cards(transactions: Iterable[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """card_token -> its transactions in the canonical order (kafka_partition, kafka_offset)."""
    cards: dict[str, list] = defaultdict(list)
    for tx in transactions:
        cards[tx["card_token"]].append(tx)
    for txs in cards.values():
        txs.sort(key=lambda t: (t["kafka_partition"], t["kafka_offset"]))
    return dict(cards)


def offline_replay(cards: Mapping[str, list], rules: FraudRules) -> tuple[list[Alert], Counter]:
    """process_card once per card, from an empty state (what a replay from the start does)."""
    stats: Counter = Counter()
    alerts: list[Alert] = []
    for txs in cards.values():
        found, _ = process_card(None, txs, rules, stats)
        alerts.extend(found)
    return alerts, stats


def comparable(record: Mapping[str, Any]) -> dict[str, Any]:
    return {name: record[name] for name in PARITY_FIELDS}


def offline_records(alerts: Iterable[Alert]) -> list[dict[str, Any]]:
    """Offline alerts as records of the contract, restricted to the compared fields."""
    return [comparable(to_record(alert, run_id="", detected_at_us=0, engine_version="")) for alert in alerts]


# ---------------------------------------------------------------------------
# Blocking checks (pure functions)
# ---------------------------------------------------------------------------
def shown(name: str, value: Any) -> Any:
    """A value that may be written in a diff or a sample: a text that could be a card
    number (13-19 digit run, or a hex field that is not 64 hex chars) is hidden."""
    if not isinstance(value, str):
        return value
    if name in HEX_FIELDS:
        return value if HEX64.match(value) else "<hidden: not 64 hex characters>"
    return "<hidden: 13-19 digit run>" if DIGIT_RUN.search(value) else value


def describe(record: Mapping[str, Any]) -> dict[str, Any]:
    return {name: shown(name, record.get(name)) for name in ("alert_id", "rule", "transaction_id")}


def parity(streaming: Sequence[Mapping[str, Any]], offline: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Alert-by-alert comparison keyed by alert_id. Every copy of a streaming alert is
    compared (a duplicate that differs is reported). Values in the result are made
    safe by shown()."""
    offline_by_id = {record["alert_id"]: comparable(record) for record in offline}
    streaming_by_id: dict[str, dict] = {}
    different: dict[str, dict] = {}
    for record in streaming:
        values = comparable(record)
        streaming_by_id.setdefault(record["alert_id"], values)
        reference = offline_by_id.get(record["alert_id"])
        if reference is None or record["alert_id"] in different:
            continue
        fields = {name: {"streaming": shown(name, values[name]), "offline": shown(name, reference[name])}
                  for name in PARITY_FIELDS if values[name] != reference[name]}
        if fields:
            different[record["alert_id"]] = {**describe(values), "fields": fields}
    extra = sorted(streaming_by_id.keys() - offline_by_id.keys())
    missing = sorted(offline_by_id.keys() - streaming_by_id.keys())
    return {
        "fields_compared": list(PARITY_FIELDS),
        "fields_excluded": list(PARITY_EXCLUDED),
        "streaming_lines": len(streaming),
        "streaming_unique": len(streaming_by_id),
        "offline": len(offline_by_id),
        "identical": len(streaming_by_id.keys() & offline_by_id.keys()) - len(different),
        "extra": [describe(streaming_by_id[a]) for a in extra],          # streaming only ("en plus")
        "missing": [describe(offline_by_id[a]) for a in missing],        # offline only ("en moins")
        "different": [different[a] for a in sorted(different)],
        "ok": not (extra or missing or different),
    }


def outside_silver(records: Sequence[Mapping[str, Any]], silver_keys: set, silver_ids: set,
                   quarantine: Mapping[tuple[int, int], str]) -> list[dict[str, Any]]:
    """Alerts whose (transaction_id, partition, offset) is not a Silver row, and where
    their source message is: poison / rejected / duplicate (quarantine), another copy of
    a Silver transaction, or unknown."""
    found = []
    for record in records:
        partition, offset = int(record["source_partition"]), int(record["source_offset"])
        if (record["transaction_id"], partition, offset) in silver_keys:
            continue
        where = quarantine.get((partition, offset))
        if where is None:
            where = "other_copy_of_a_silver_transaction" if record["transaction_id"] in silver_ids else "unknown"
        found.append({**describe(record), "source": f"p{partition}/o{offset}", "where": where})
    return found


def pan_problems(records: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """(problems, number of text values checked). A problem names the line and the
    field, never the value."""
    problems, checked = [], 0
    for line, record in enumerate(records, start=1):
        for name, value in record.items():
            if not isinstance(value, str):
                continue
            checked += 1
            if name in HEX_FIELDS:
                if not HEX64.match(value):
                    problems.append({"line": line, "field": name, "problem": "not 64 hex characters"})
            elif DIGIT_RUN.search(value):
                problems.append({"line": line, "field": name, "problem": "run of 13 to 19 digits"})
    return problems, checked


def duplicated_ids(records: Sequence[Mapping[str, Any]]) -> list[str]:
    counts = Counter(record["alert_id"] for record in records)
    return sorted(shown("alert_id", a) for a, n in counts.items() if n > 1)


# ---------------------------------------------------------------------------
# Published measures (pure functions)
# ---------------------------------------------------------------------------
def producer_runs(kafka_timestamps_us: Iterable[int]) -> list[dict[str, int]]:
    """Maximal stretches of Bronze messages (all partitions) without a gap > RUN_GAP_US."""
    times = sorted(int(t) for t in kafka_timestamps_us)
    runs: list[dict[str, int]] = []
    for t in times:
        if runs and t - runs[-1]["end_us"] <= RUN_GAP_US:
            runs[-1]["end_us"] = t
            runs[-1]["messages"] += 1
        else:
            runs.append({"start_us": t, "end_us": t, "messages": 1})
    return runs


def run_of(timestamp_us: int, runs: Sequence[Mapping[str, int]]) -> int:
    """Index of the run that contains this kafka_timestamp (the last run started before it)."""
    return max(0, bisect.bisect_right([r["start_us"] for r in runs], int(timestamp_us)) - 1)


def iso(timestamp_us: int) -> str:
    return datetime.fromtimestamp(timestamp_us / US, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z"


def overall_metrics(alerted_by_rule: Mapping[str, set], labels: Mapping[str, str | None],
                    detectable: Mapping[str, set]) -> dict[str, Any]:
    """Every rule together. alerted = transactions with at least one alert; fn = labelled
    fraud with no alert at all; right type and recalls count a fraud as caught only by
    the rule of its own type."""
    pairs = [(tid, rule) for rule in RULES for tid in alerted_by_rule[rule]]
    alerted = {tid for tid, _ in pairs}
    labelled = {tid for tid, label in labels.items() if label is not None}
    tp = {tid for tid in alerted if labels[tid] is not None}
    caught = {tid for tid, rule in pairs if labels[tid] == rule}
    all_detectable = set().union(*(detectable[rule] for rule in RULES))
    return {
        "alerts": len(pairs), "alerted": len(alerted), "tp": len(tp), "fp": len(alerted - tp),
        "labelled": len(labelled), "fn": len(labelled - alerted),
        "detectable": len(all_detectable), "detectable_alerted": len(all_detectable & caught),
        "precision": ratio(len(tp), len(alerted)),
        "precision_right_type": ratio(sum(1 for tid, rule in pairs if labels[tid] == rule), len(pairs)),
        "recall_raw": ratio(len(caught & labelled), len(labelled)),
        "recall_detectable": ratio(len(all_detectable & caught), len(all_detectable)),
    }


def velocity_episodes(cards: Mapping[str, list], labels: Mapping[str, str | None], detectable_ids: set,
                      alerted_ids: set, runs: Sequence[Mapping[str, int]]) -> dict[str, Any]:
    """Episodes = VELOCITY-labelled transactions of one card, in canonical order, a new
    episode after a gap > EPISODE_GAP_US of event_time (same definition as phase 0).
    An episode is detectable if one of its transactions is, detected if one is alerted."""
    episodes = []
    for txs in cards.values():
        current = None
        for tx in txs:
            if labels[tx["transaction_id"]] != VELOCITY:
                continue
            if current is not None and tx["event_time_us"] - current["last_event_us"] <= EPISODE_GAP_US:
                current["ids"].append(tx["transaction_id"])
            else:
                current = {"ids": [tx["transaction_id"]], "run": run_of(tx["kafka_timestamp_us"], runs)}
                episodes.append(current)
            current["last_event_us"] = tx["event_time_us"]
            current["last_kafka_us"] = tx["kafka_timestamp_us"]
    detectable = [e for e in episodes if any(i in detectable_ids for i in e["ids"])]
    detected = [e for e in detectable if any(i in alerted_ids for i in e["ids"])]
    hidden = [e for e in episodes if not any(i in detectable_ids for i in e["ids"])]
    before_end = sorted(round((runs[e["run"]]["end_us"] - e["last_kafka_us"]) / US, 1) for e in hidden) if runs else []
    return {
        "definition": f"VELOCITY-labelled transactions of one card, canonical order, new episode after "
                      f"> {EPISODE_GAP_US // US} s of event_time",
        "episodes": len(episodes),
        "detectable": len(detectable),
        "detected": len(detected),
        "recall_detectable": ratio(len(detected), len(detectable)),
        "alerted_but_not_detectable": sum(1 for e in hidden if any(i in alerted_ids for i in e["ids"])),
        "size_distribution": {str(k): v for k, v in sorted(Counter(len(e["ids"]) for e in episodes).items())},
        "not_detectable": {
            "count": len(hidden),
            "by_run": {str(k): v for k, v in sorted(Counter(e["run"] for e in hidden).items())},
            "sizes": {str(k): v for k, v in sorted(Counter(len(e["ids"]) for e in hidden).items())},
            "seconds_before_end_of_run": before_end,
        },
    }


def velocity_window(card: Sequence[Mapping[str, Any]], tx: Mapping[str, Any], rules: FraudRules) -> list:
    """Transactions of the card up to tx (canonical order) with event_time in [t - window, t]."""
    t = tx["event_time_us"]
    window = []
    for other in card:
        if t - rules.velocity_window_us <= other["event_time_us"] <= t:
            window.append(other)
        if other["transaction_id"] == tx["transaction_id"]:
            break
    return window


def geo_position_before(card: Sequence[Mapping[str, Any]], transaction_id: str,
                        rules: FraudRules) -> Mapping[str, Any] | None:
    """The transaction that set the card's position just before transaction_id, found by
    replaying the card one transaction at a time with the engine itself."""
    state: CardState | None = None
    position = None
    for tx in card:
        if tx["transaction_id"] == transaction_id:
            return position
        before = None if state is None else (state.geo_lat, state.geo_lon, state.geo_time_us)
        _, state = process_card(state, [tx], rules)
        if (state.geo_lat, state.geo_lon, state.geo_time_us) != before and state.geo_time_us is not None:
            position = tx
    return None


def unexpected_alerts(unique: Sequence[Mapping[str, Any]], cards: Mapping[str, list],
                      labels: Mapping[str, str | None], rules: FraudRules,
                      runs: Sequence[Mapping[str, int]]) -> list[dict[str, Any]]:
    """Every alert of a rule on a Silver transaction NOT labelled with that rule: a false
    positive (no fraud) or a fraud of another type, with its producer run and cause."""
    by_id = {tx["transaction_id"]: tx for txs in cards.values() for tx in txs}
    found = []
    for record in sorted(unique, key=lambda r: (r["rule"], r["source_kafka_timestamp"], r["alert_id"])):
        tx = by_id.get(record["transaction_id"])
        if tx is None or labels[tx["transaction_id"]] == record["rule"]:
            continue  # outside Silver (check b) or right type
        label = labels[tx["transaction_id"]]
        card = cards[tx["card_token"]]
        run = run_of(tx["kafka_timestamp_us"], runs)
        entry: dict[str, Any] = {
            "rule": record["rule"], "transaction_id": tx["transaction_id"],
            "card_token_prefix": tx["card_token"][:TOKEN_PREFIX], "label": label, "run": run,
            "kafka_timestamp": iso(tx["kafka_timestamp_us"]), "metric_value": record["metric_value"],
            "channel": tx["channel"], "city": tx["city"],
        }
        inter_run, after_fraud = False, False
        if record["rule"] == VELOCITY:
            window = velocity_window(card, tx, rules)
            runs_in = sorted({run_of(w["kafka_timestamp_us"], runs) for w in window})
            entry["context"] = {
                "transactions_in_window": len(window), "runs_in_window": runs_in,
                "labels_in_window": {str(k): v for k, v in sorted(Counter(str(labels[w["transaction_id"]])
                                                                          for w in window).items())},
            }
            inter_run = len(runs_in) > 1
        elif record["rule"] == GEO_IMPOSSIBLE:
            position = geo_position_before(card, tx["transaction_id"], rules)
            if position is not None:
                start, end = rules.cities[position["city"]], rules.cities[tx["city"]]
                position_run = run_of(position["kafka_timestamp_us"], runs)
                entry["context"] = {
                    "from_city": position["city"], "to_city": tx["city"],
                    "distance_km": round(haversine_km(start[0], start[1], end[0], end[1]), 1),
                    "delta_s": round((tx["event_time_us"] - position["event_time_us"]) / US, 1),
                    "position_run": position_run, "position_label": labels[position["transaction_id"]],
                    "position_kafka_timestamp": iso(position["kafka_timestamp_us"]),
                }
                inter_run = position_run != run
                after_fraud = labels[position["transaction_id"]] is not None
        if label is not None:
            entry["cause"] = "other_fraud_type"
        elif inter_run:
            entry["cause"] = "inter_run_artifact"
        elif after_fraud:
            entry["cause"] = "after_a_fraud"
        else:
            entry["cause"] = "true_false_positive"
        found.append(entry)
    return found


def conservation(counts: Mapping[str, int], processed: int) -> dict[str, Any]:
    """The step-4 law in the terms of the job summary (recomputed on the lake)."""
    valid = counts["silver"] + counts["duplicates"]
    return {
        "lines": [
            f"{counts['bronze']} = {counts['poison']} + {counts['rejected']} + {valid}",
            f"{valid} = {counts['silver']} + {counts['duplicates']}",
        ],
        "meaning": ["messages = poison + rejected by the Silver rules + valid",
                    "valid = unique transactions processed + duplicates ignored"],
        "holds": counts["bronze"] == counts["poison"] + counts["rejected"] + valid,
        "offline_processed_equals_silver": processed == counts["silver"],
        **dict(counts),
    }


def simulation_recall(path: Path = SIMULATION_PROOF) -> dict[str, Any] | None:
    """AMOUNT_OUTLIER figures of the in-memory simulation (fraud-sim), or None."""
    if not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    amount = data["rules"][AMOUNT_OUTLIER]
    log_variant = data.get("amount_outlier_log_amount_variant", {})
    return {
        "proof": f"docs/preuves/{path.name}",
        "amount_outlier": {k: amount[k] for k in ("alerted", "fp", "detectable", "detectable_alerted",
                                                  "precision", "recall_detectable", "recall_raw")},
        "log_amount_variant": {k: log_variant.get(k) for k in ("alerted", "fp", "detectable_alerted",
                                                               "precision", "recall_detectable")},
    }


# ---------------------------------------------------------------------------
# The evaluation (pure: tested on hand-made inputs)
# ---------------------------------------------------------------------------
def evaluate(records: Sequence[Mapping[str, Any]], inputs: LakeInputs, rules: FraudRules, run_id: str,
             expected_alerts: int) -> dict[str, Any]:
    cards = canonical_cards(inputs.transactions)
    labels = inputs.labels
    offline, stats = offline_replay(cards, rules)
    par = parity(records, offline_records(offline))

    silver_keys = {(tx["transaction_id"], tx["kafka_partition"], tx["kafka_offset"]) for tx in inputs.transactions}
    outside = outside_silver(records, silver_keys, set(labels), inputs.quarantine)
    pan, text_values = pan_problems(records)
    duplicates = duplicate_count(record["alert_id"] for record in records)

    unique, seen = [], set()  # first copy of each alert_id, in file order
    for record in records:
        if record["alert_id"] not in seen:
            seen.add(record["alert_id"])
            unique.append(record)
    detectable = detectable_by_construction(cards, labels, rules)
    alerted_by_rule = {rule: {r["transaction_id"] for r in unique if r["rule"] == rule and r["transaction_id"] in labels}
                       for rule in RULES}
    per_rule = {}
    for rule in RULES:
        metrics = rule_metrics(rule, alerted_by_rule[rule], labels, detectable[rule]).as_dict()
        per_rule[rule] = {**metrics, "evaluable": metrics["detectable"] > 0}
    recall_parts, recall_ok = [], True
    for rule in RULES:
        m = per_rule[rule]
        if not m["evaluable"]:
            recall_parts.append(f"{rule} non evaluable (0 detectable)")
        else:
            recall_parts.append(f"{rule} {m['detectable_alerted']}/{m['detectable']}")
            recall_ok &= m["detectable_alerted"] == m["detectable"]

    runs = producer_runs(inputs.bronze_kafka_timestamps_us)
    checks = [
        Check("a_parity", par["ok"],
              f"{par['streaming_unique']} streaming vs {par['offline']} offline: {len(par['extra'])} extra, "
              f"{len(par['missing'])} missing, {len(par['different'])} different",
              tuple([{"missing": m} for m in par["missing"][:SAMPLE]] + [{"extra": e} for e in par["extra"][:SAMPLE]]
                    + [{"different": d} for d in par["different"][:SAMPLE]])),
        Check("b_in_silver", not outside, f"{len(records) - len(outside)}/{len(records)} alerts on a Silver row",
              tuple(outside[:SAMPLE])),
        Check("c_recall", recall_ok, "recall on detectable: " + ", ".join(recall_parts)),
        Check("d_no_pan", not pan, f"{len(pan)} problem(s) in {text_values} text values", tuple(pan[:SAMPLE])),
        Check("e1_unique_ids", duplicates == 0, f"{duplicates} duplicate copy(ies) of an alert_id",
              tuple(duplicated_ids(records)[:SAMPLE])),
        Check("e2_job_total", len(records) == expected_alerts,
              f"{len(records)} alerts in the file, {expected_alerts} in the job summary"),
    ]
    unexpected = unexpected_alerts(unique, cards, labels, rules, runs)
    velocity_ids = alerted_by_rule[VELOCITY]
    history = [len(txs) for txs in cards.values()]
    return {
        "run_id": run_id,
        "result": "OK" if all(c.ok for c in checks) else "FAILED",
        "ok": all(c.ok for c in checks),
        "checks": [asdict(c) for c in checks],
        "parity": par,
        "streaming": {
            "lines": len(records), "unique_alerts": len(unique),
            "by_rule": {rule: sum(1 for r in unique if r["rule"] == rule) for rule in RULES},
            "engine_versions": sorted({str(r["engine_version"]) for r in records}),
        },
        "offline_replay": {
            "configuration": {"engine_version": rules.engine_version,
                              "geo_update_position_on_alert": rules.geo_update_position_on_alert},
            "transactions": len(inputs.transactions), "cards": len(cards),
            "processed": stats["processed"], "duplicates_ignored": stats["duplicates_ignored"],
            "geo_unknown_city": stats["geo_unknown_city"], "alerts": len(offline),
            "by_rule": {rule: sum(1 for a in offline if a.rule == rule) for rule in RULES},
        },
        "metrics": {"per_rule": per_rule, "overall": overall_metrics(alerted_by_rule, labels, detectable)},
        "velocity": {
            "per_transaction": {"labelled": per_rule[VELOCITY]["labelled"], "detectable": per_rule[VELOCITY]["detectable"],
                                "detectable_alerted": per_rule[VELOCITY]["detectable_alerted"]},
            "per_episode": velocity_episodes(cards, labels, detectable[VELOCITY], velocity_ids, runs),
        },
        "amount_outlier": {
            "evaluable": per_rule[AMOUNT_OUTLIER]["evaluable"],
            "labelled": per_rule[AMOUNT_OUTLIER]["labelled"],
            "not_detectable_reasons": dict(detectable["_reasons"]),
            "min_history": rules.outlier_min_history,
            "max_transactions_per_card": max(history) if history else 0,
            "cards_with_more_than_min_history": sum(1 for n in history if n > rules.outlier_min_history),
            "simulation": simulation_recall(),
        },
        "unexpected_alerts": unexpected,
        "unexpected_summary": {rule: {cause: n for cause, n in sorted(Counter(e["cause"] for e in unexpected
                                                                              if e["rule"] == rule).items())}
                               for rule in RULES},
        "producer_runs": [{"run": i, "start": iso(r["start_us"]), "end": iso(r["end_us"]), "messages": r["messages"]}
                          for i, r in enumerate(runs)],
        "conservation": conservation(inputs.counts, stats["processed"]),
        "lake_versions": dict(inputs.versions),
    }


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------
def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{100 * value:.1f} %"


def pct_fr(value: float | None) -> str:
    return "—" if value is None else f"{100 * value:.1f} %".replace(".", ",")


def num_fr(value: int) -> str:
    return f"{int(value):,}".replace(",", " ")


def console_lines(result: Mapping[str, Any]) -> list[str]:
    """ASCII summary of an evaluation (no value of any alert)."""
    off, stream = result["offline_replay"], result["streaming"]
    lines = [
        f"offline replay    : {off['transactions']} transactions, {off['cards']} cards -> {off['alerts']} alerts "
        f"({', '.join(f'{r} {n}' for r, n in off['by_rule'].items())}), processed {off['processed']}",
        f"streaming file    : {stream['lines']} lines, {stream['unique_alerts']} unique alerts "
        f"({', '.join(f'{r} {n}' for r, n in stream['by_rule'].items())})",
        f"conservation      : {' ; '.join(result['conservation']['lines'])} "
        f"({'holds' if result['conservation']['holds'] else 'BROKEN'})",
        "blocking checks:",
    ]
    for check in result["checks"]:
        lines.append(f"  {'OK    ' if check['ok'] else 'FAILED'} {check['name']:<14} {check['summary']}")
        if not check["ok"]:
            for item in check["sample"][:SAMPLE]:
                lines.append(f"         {json.dumps(item, ensure_ascii=True, sort_keys=True)}")
    lines.append("metrics (not blocking):")
    for rule, m in list(result["metrics"]["per_rule"].items()) + [("overall", result["metrics"]["overall"])]:
        recall = (f"{pct(m['recall_detectable'])} ({m['detectable_alerted']}/{m['detectable']})"
                  if m["detectable"] else "non evaluable (0 detectable)")
        alerts = m.get("alerts", m["alerted"])
        lines.append(f"  {rule:<15} alerts {alerts:>4} tp {m['tp']:>4} fp {m['fp']:>3} fn {m['fn']:>4} | precision "
                     f"{pct(m['precision'])}, right type {pct(m['precision_right_type'])}, raw recall "
                     f"{pct(m['recall_raw'])} | recall on detectable {recall}")
    episodes = result["velocity"]["per_episode"]
    hidden = episodes["not_detectable"]
    seconds = hidden["seconds_before_end_of_run"]
    lines.append(f"velocity episodes : {episodes['episodes']}, detectable {episodes['detectable']}, detected "
                 f"{episodes['detected']} | not detectable {hidden['count']} (by run {hidden['by_run']}, "
                 f"{seconds[0] if seconds else '-'}..{seconds[-1] if seconds else '-'} s before the end of their run)")
    summary = " | ".join(f"{rule} {sum(c.values())} {dict(c)}" for rule, c in result["unexpected_summary"].items())
    lines.append(f"off-type alerts   : {summary}")
    return lines


def render_markdown(result: Mapping[str, Any], context: Mapping[str, Any]) -> str:
    """French report of docs/preuves/etape5_fraud_metrics.md (cards: token prefix only)."""
    per_rule, overall = result["metrics"]["per_rule"], result["metrics"]["overall"]
    off, stream, cons = result["offline_replay"], result["streaming"], result["conservation"]
    episodes = result["velocity"]["per_episode"]
    names = {
        "a_parity": "a) parité streaming = rejeu hors ligne (par alert_id)",
        "b_in_silver": "b) transactions alertées présentes dans Silver",
        "c_recall": "c) rappel sur détectables = 100 %",
        "d_no_pan": "d) aucun PAN (alert_id et card_token hexadécimaux, aucune suite de 13 à 19 chiffres)",
        "e1_unique_ids": "e1) aucun alert_id en double",
        "e2_job_total": "e2) nombre d'alertes = total du résumé du job",
    }
    ok_count = sum(1 for c in result["checks"] if c["ok"])
    out = [
        "# Étape 5 — évaluation du moteur de fraude",
        "",
        f"Run `{result['run_id']}`, évalué le {context['generated_at'][:19].replace('T', ' ')} UTC, "
        f"en {context['duration_s']} s (pic mémoire du processus : {context['peak_rss_mib']} Mio).",
        f"Commande : `{context['command']}` (conteneur quality, delta-rs, sans JVM).",
        f"Configuration du rejeu hors ligne : `config/fraud_rules.yaml` actuelle, engine_version "
        f"{off['configuration']['engine_version']}, update_position_on_alert = "
        f"{str(off['configuration']['geo_update_position_on_alert']).lower()} ; engine_version du run : "
        f"{', '.join(stream['engine_versions'])}.",
        "Aucune valeur de carte dans ce rapport : une carte n'apparaît que par les "
        f"{TOKEN_PREFIX} premiers caractères de son jeton salé.",
        "",
        f"## Résultat : {'OK' if result['ok'] else 'ÉCHEC'} ({ok_count} contrôles bloquants sur {len(result['checks'])})",
        "",
        "| Contrôle bloquant | Résultat | Détail |",
        "|---|---|---|",
    ]
    for check in result["checks"]:
        out.append(f"| {names[check['name']]} | {'OK' if check['ok'] else 'ÉCHEC'} | {check['summary']} |")
    out += [
        "",
        "## Entrées",
        "",
        f"- Alertes du run : `{context['alerts_file']}`, {stream['lines']} lignes, sha256 `{context['alerts_sha256']}`.",
    ]
    meta = context.get("dump_meta")
    if meta:
        offsets = ", ".join(f"p{p} {o['start']}..{o['end']}" for p, o in sorted(meta["snapshot_offsets"].items()))
        out.append(f"- Extraction `fraud-dump` du {meta['extracted_at'][:19].replace('T', ' ')} UTC : topic "
                   f"{meta['topic']}, offsets {offsets}, {meta['messages_read']} messages lus, "
                   f"{meta['alerts_of_the_run']} alertes du run, erreurs de décodage "
                   f"{sum(meta['decode_errors'].values())}.")
    versions = ", ".join(f"{name} v{version}" for name, version in sorted(result["lake_versions"].items()))
    out += [
        f"- Tables du lac lues (version Delta) : {versions}.",
        "",
        "## Loi de conservation (recalculée sur le lac, termes du résumé du job)",
        "",
        f"- {num_fr(cons['bronze'])} = {num_fr(cons['poison'])} + {num_fr(cons['rejected'])} + "
        f"{num_fr(cons['silver'] + cons['duplicates'])} : messages = poison + rejetés par les règles Silver + valides.",
        f"- {num_fr(cons['silver'] + cons['duplicates'])} = {num_fr(cons['silver'])} + {num_fr(cons['duplicates'])} : "
        "valides = transactions uniques traitées + doublons ignorés.",
        f"- Rejeu hors ligne : {num_fr(off['transactions'])} transactions Silver sur {num_fr(off['cards'])} cartes, "
        f"{num_fr(off['processed'])} traitées, {off['duplicates_ignored']} doublon (Silver est déjà dédoublonné), "
        f"{off['geo_unknown_city']} paiement en ville inconnue ; {num_fr(off['alerts'])} alertes "
        f"({', '.join(f'{r} {n}' for r, n in off['by_rule'].items())}).",
        "",
        "## Mesures par règle (non bloquantes)",
        "",
        "| Règle | Alertes | VP | FP | FN | Précision | Précision « bon type » | Rappel brut | Rappel sur détectables |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for rule in RULES:
        m = per_rule[rule]
        if m["evaluable"]:
            raw = f"{pct_fr(m['recall_raw'])} ({m['tp_right_type']}/{m['labelled']})"
            det = f"{pct_fr(m['recall_detectable'])} ({m['detectable_alerted']}/{m['detectable']})"
            precision, right = pct_fr(m["precision"]), pct_fr(m["precision_right_type"])
        else:
            precision = right = raw = "—"
            det = "non évaluable (0 détectable)"
        out.append(f"| {rule} | {m['alerted']} | {m['tp']} | {m['fp']} | {m['fn']} | {precision} | {right} | {raw} | {det} |")
    out += [
        f"| Global | {overall['alerts']} | {overall['tp']} | {overall['fp']} | {overall['fn']} | "
        f"{pct_fr(overall['precision'])} | {pct_fr(overall['precision_right_type'])} | "
        f"{pct_fr(overall['recall_raw'])} | {pct_fr(overall['recall_detectable'])} "
        f"({overall['detectable_alerted']}/{overall['detectable']}) |",
        "",
        "Définitions. Par règle R : alertes = transactions alertées par R ; VP = alertées et étiquetées fraude "
        "(tout type) ; FP = alertées sans fraude ; FN = étiquetées R et non alertées par R ; précision = VP / "
        "alertes ; précision « bon type » = alertées et étiquetées R / alertes ; rappel brut = étiquetées R "
        "alertées / étiquetées R ; rappel sur détectables = détectables alertées / détectables (détectable : "
        "visible par construction, calculé sur les données et les étiquettes seulement, "
        "`metrics.detectable_by_construction`). Global : alertes = couples (transaction, règle) ; VP, FP et "
        "précision portent sur les transactions alertées ; FN = fraudes sans aucune alerte ; une fraude ne "
        "compte comme trouvée (« bon type », rappels) que par la règle de son type.",
        "",
        "## VELOCITY : par transaction et par épisode",
        "",
        f"- Par transaction : {result['velocity']['per_transaction']['detectable_alerted']} alertées sur "
        f"{result['velocity']['per_transaction']['detectable']} détectables, "
        f"{result['velocity']['per_transaction']['labelled']} étiquetées. Seules les transactions à partir de la "
        "5e d'une rafale dans la fenêtre de 10 min sont détectables : les 4 premières ne peuvent pas l'être.",
        f"- Par épisode ({episodes['definition']}) : {episodes['detected']} détectés sur {episodes['detectable']} "
        f"détectables, {episodes['episodes']} épisodes ; tailles {episodes['size_distribution']}.",
    ]
    hidden = episodes["not_detectable"]
    if hidden["count"]:
        seconds = hidden["seconds_before_end_of_run"]
        by_run = ", ".join(f"run {k} : {v}" for k, v in hidden["by_run"].items())
        out.append(f"- {hidden['count']} épisodes non détectables ({by_run} ; tailles {hidden['sizes']}) : rafales "
                   f"tronquées, leur dernière transaction arrive {str(seconds[0]).replace('.', ',')} à "
                   f"{str(seconds[-1]).replace('.', ',')} s avant la fin de leur run (arrêt du générateur au milieu "
                   "d'une rafale).")
    out += [
        "",
        "## Alertes hors type (faux positifs et fraudes d'un autre type)",
        "",
    ]
    if not result["unexpected_alerts"]:
        out.append("Aucune.")
    else:
        out += ["| Règle | Transaction | Carte (jeton) | Étiquette | Run | Contexte | Cause |", "|---|---|---|---|---:|---|---|"]
        for e in result["unexpected_alerts"]:
            ctx = e.get("context", {})
            if e["rule"] == GEO_IMPOSSIBLE and ctx:
                detail = (f"{ctx['from_city']} (run {ctx['position_run']}) → {ctx['to_city']}, "
                          f"{str(ctx['distance_km']).replace('.', ',')} km en {str(ctx['delta_s']).replace('.', ',')} s, "
                          f"{num_fr(round(e['metric_value']))} km/h")
            elif e["rule"] == VELOCITY and ctx:
                detail = (f"{ctx['transactions_in_window']} transactions dans la fenêtre, runs "
                          f"{ctx['runs_in_window']}")
            else:
                detail = "—"
            out.append(f"| {e['rule']} | `{e['transaction_id']}` | `{e['card_token_prefix']}…` | "
                       f"{e['label'] or 'aucune'} | {e['run']} | {detail} | {CAUSES[e['cause']]} |")
        out += ["", "Répartition : " + " ; ".join(
            f"{rule} : " + (", ".join(f"{CAUSES[c]} {n}" for c, n in causes.items()) or "aucune")
            for rule, causes in result["unexpected_summary"].items()) + "."]
    amount = result["amount_outlier"]
    out += [
        "",
        "## AMOUNT_OUTLIER : non évaluable sur ce jeu" if not amount["evaluable"] else "## AMOUNT_OUTLIER",
        "",
        f"- {amount['labelled']} fraudes AMOUNT_OUTLIER étiquetées, 0 détectable : il faut {amount['min_history']} "
        f"transactions d'historique sur la carte, et la carte la plus active du lac en a "
        f"{amount['max_transactions_per_card']} au total ({amount['cards_with_more_than_min_history']} carte au-delà "
        f"de {amount['min_history']}). Raisons : {amount['not_detectable_reasons']}. Aucune précision ni aucun "
        "rappel n'est publié pour cette règle sur le lac." if not amount["evaluable"] else "",
    ]
    sim = amount.get("simulation")
    if sim:
        a, lv = sim["amount_outlier"], sim["log_amount_variant"]
        out.append(f"- Simulation en mémoire (`{sim['proof']}`, `.\\pf.ps1 fraud-sim`) : rappel sur détectables "
                   f"{pct_fr(a['recall_detectable'])} ({a['detectable_alerted']}/{a['detectable']}), précision "
                   f"{pct_fr(a['precision'])} ({a['alerted']} alertes, {a['fp']} FP) ; variante sur log(montant), "
                   f"comparaison seulement : précision {pct_fr(lv['precision'])}, rappel sur détectables "
                   f"{pct_fr(lv['recall_detectable'])}.")
    out += [
        "",
        "## Lancements du générateur (runs : pas de trou de plus de 120 s de kafka_timestamp dans Bronze)",
        "",
        "| Run | Début (UTC) | Fin (UTC) | Messages |",
        "|---:|---|---|---:|",
    ]
    for r in result["producer_runs"]:
        out.append(f"| {r['run']} | {r['start']} | {r['end']} | {num_fr(r['messages'])} |")
    out += [
        "",
        "## Reproduire",
        "",
        "```powershell",
        f".\\pf.ps1 fraud-dump -RunId {result['run_id']}      # hôte : Kafka -> data/fraud/ (kafka, schema-registry)",
        f".\\pf.ps1 fraud-eval -RunId {result['run_id']} -ExpectedAlerts {stream['lines'] if result['ok'] else '<n>'}"
        "   # conteneur quality (minio)",
        "```",
        "",
        f"Détail alerte par alerte de la parité : `docs/preuves/{PARITY_JSON.name}` ; toutes les mesures : "
        f"`docs/preuves/{PROOF_JSON.name}`.",
        "",
    ]
    return "\n".join(line for line in out if line is not None)


# ---------------------------------------------------------------------------
# I/O (quality container)
# ---------------------------------------------------------------------------
def read_alerts(path: Path) -> list[dict[str, Any]]:
    """Lines of an extraction; every field of the contract is required."""
    records = []
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                raise AlertsFileError(f"{path.name} line {number}: not a JSON object") from None
            if not isinstance(record, dict):
                raise AlertsFileError(f"{path.name} line {number}: not a JSON object")
            missing = [name for name in ALERT_FIELDS if name not in record]
            if missing:
                raise AlertsFileError(f"{path.name} line {number}: fields {missing} missing")
            records.append(record)
    return records


def read_rows(path: str, columns: Sequence[str]) -> tuple[list[dict[str, Any]], int]:
    """(rows as dicts, Delta version) of the given columns; timestamps as integer
    microseconds since the epoch (exact: the lake stores microseconds)."""
    import pyarrow as pa

    from payflow.quality import lake_io

    table = lake_io.open_table(path)
    available = {f.name for f in table.schema().fields}
    missing = [c for c in columns if c not in available]
    if missing:
        raise KeyError(f"columns {missing} not found in {settings.delta_rs_uri(path)}")
    arrow = table.to_pyarrow_dataset().to_table(columns=list(columns))  # complete scan (lake_io.read_first_rows)
    for index, column in enumerate(arrow.schema):
        if pa.types.is_timestamp(column.type):
            if column.type.unit != "us":
                raise ValueError(f"{column.name}: timestamp unit {column.type.unit}, expected us")
            arrow = arrow.set_column(index, column.name, arrow.column(index).cast(pa.int64()))
    return arrow.to_pylist(), table.version()


def load_lake_inputs() -> LakeInputs:
    silver, silver_version = read_rows(settings.SILVER_TRANSACTIONS, SILVER_COLUMNS)
    bronze, bronze_version = read_rows(settings.BRONZE_TRANSACTIONS, ["kafka_timestamp"])
    rejected, rejected_version = read_rows(settings.QUARANTINE_REJECTED, ["bronze_record_id", "rejection_reasons"])
    duplicates, duplicates_version = read_rows(settings.QUARANTINE_DUPLICATES, ["bronze_record_id"])
    quarantine: dict[tuple[int, int], str] = {}
    for row in rejected:
        quarantine[split_record_id(row["bronze_record_id"])] = (
            POISON if DECODE_ERROR in (row["rejection_reasons"] or []) else REJECTED)
    for row in duplicates:
        quarantine[split_record_id(row["bronze_record_id"])] = DUPLICATE
    kinds = Counter(quarantine.values())
    return LakeInputs(
        transactions=[engine_transaction(row) for row in silver],
        labels={row["transaction_id"]: label_of(row) for row in silver},
        bronze_kafka_timestamps_us=[int(row["kafka_timestamp"]) for row in bronze],
        quarantine=quarantine,
        counts={"bronze": len(bronze), "poison": kinds[POISON], "rejected": kinds[REJECTED],
                "duplicates": len(duplicates), "silver": len(silver)},
        versions={"silver.transactions": silver_version, "bronze.transactions": bronze_version,
                  "quarantine.transactions_rejected": rejected_version,
                  "quarantine.transactions_duplicates": duplicates_version},
    )


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_proofs(result: Mapping[str, Any], context: Mapping[str, Any]) -> list[Path]:
    full = {**{k: v for k, v in result.items() if k != "parity"}, "context": dict(context),
            "parity_summary": {k: (len(v) if isinstance(v, list) and k in ("extra", "missing", "different") else v)
                               for k, v in result["parity"].items()}}
    PROOF_JSON.parent.mkdir(parents=True, exist_ok=True)
    PROOF_JSON.write_text(json.dumps(full, indent=2, sort_keys=True, ensure_ascii=True) + "\n", encoding="utf-8")
    PARITY_JSON.write_text(json.dumps({"run_id": result["run_id"], "alerts_sha256": context["alerts_sha256"],
                                       **result["parity"]}, indent=2, sort_keys=True, ensure_ascii=True) + "\n",
                           encoding="utf-8")
    PROOF_MD.write_text(render_markdown(result, context), encoding="utf-8")
    return [PROOF_JSON, PROOF_MD, PARITY_JSON]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m payflow.fraud.evaluate", description=__doc__.split("\n\n")[0])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected-alerts", type=int, required=True,
                        help="number of alerts of the job summary (line 'alerts' of fraud-stream)")
    parser.add_argument("--alerts", type=Path, default=None,
                        help="alerts file (default: data/fraud/alerts_<run_id>.jsonl)")
    parser.add_argument("--no-proofs", action="store_true", help="print only, write no proof")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    from payflow.quality import lake_io

    args = parse_args(argv)
    print(f"PayFlow - etape 5 - evaluation du moteur de fraude, run {args.run_id}", flush=True)
    if not RUN_ID_PATTERN.match(args.run_id) or args.expected_alerts < 0:
        print("[ERROR] invalid --run-id (replay-YYYYMMDDTHHMMSSZ or live-...) or negative --expected-alerts")
        return 2
    path = args.alerts or alerts_path(args.run_id)
    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    try:
        records = read_alerts(path)
    except (OSError, AlertsFileError) as exc:
        print(f"[ERROR] alerts file unreadable: {exc} (run .\\pf.ps1 fraud-dump -RunId {args.run_id} first)")
        return 2
    other_runs = sorted({str(r["run_id"]) for r in records} - {args.run_id})
    if other_runs:
        print(f"[ERROR] {path.name} holds alerts of other runs {other_runs}: not an extraction of {args.run_id}")
        return 2
    digest = sha256_of(path)
    print(f"alerts file       : {path} ({len(records)} lines, sha256 {digest})", flush=True)
    rules = load_fraud_rules()
    inputs = load_lake_inputs()
    print(f"lake              : {', '.join(f'{k} v{v}' for k, v in sorted(inputs.versions.items()))}", flush=True)
    result = evaluate(records, inputs, rules, args.run_id, args.expected_alerts)
    for line in console_lines(result):
        print(line)
    duration = round(time.monotonic() - t0, 1)
    peak = lake_io.log_peak("fraud-eval")
    if args.no_proofs:
        print("proofs            : not written (--no-proofs)")
    else:
        meta_file = meta_path(args.run_id)
        context = {
            "generated_at": started.isoformat(), "duration_s": duration, "peak_rss_mib": round(peak),
            "command": f".\\pf.ps1 fraud-eval -RunId {args.run_id} -ExpectedAlerts {args.expected_alerts}",
            "alerts_file": f"data/fraud/{path.name}", "alerts_sha256": digest,
            "dump_meta": json.loads(meta_file.read_text(encoding="utf-8")) if meta_file.exists() else None,
        }
        for proof in write_proofs(result, context):
            print(f"proof             : {proof}")
    print(f"duration          : {duration} s")
    print("RESULT: OK - every blocking check passed" if result["ok"]
          else "RESULT: FAILED - at least one blocking check failed")
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see payflow.quality.lake_io.exit_process
    # (code 139 during the interpreter shutdown after delta-rs reads, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
