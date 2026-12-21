"""Deterministic simulation of the fraud engine on generated events (HOST only).

Why: on the lake no card has 10 transactions of history (step 5 phase 0: 60 297
cards for 65 330 transactions), so AMOUNT_OUTLIER cannot be measured there. Here the
generator runs IN MEMORY with a simulated clock and a small pool of customers, so
that cards build a history, and its events go straight to process_card().

    .\\pf.ps1 fraud-sim   ->  docs/preuves/etape5_outlier_simulation.json

Nothing is sent to Kafka, nothing is written but the proof (counts only). The PAN of
each generated event is read in memory to compute a token with a fixed simulation
salt (NOT the platform salt: these tokens never leave the process) and is never
copied into a transaction of the engine, an alert or the proof.
Imports the generator package (repository root): never used in the Spark image.
"""

from __future__ import annotations

import json
import math
import sys
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Any

from payflow.common.pii import pan_token
from payflow.common.settings import PROOFS_DIR, SilverRules, load_silver_rules
from payflow.fraud.alert import AMOUNT_OUTLIER, GEO_IMPOSSIBLE, RULES
from payflow.fraud.config import FraudRules, load_fraud_rules
from payflow.fraud.metrics import detectable_by_construction as _detectable
from payflow.fraud.metrics import rule_metrics
from payflow.fraud.rules import amount_mad, process_card

PROOF_FILE = PROOFS_DIR / "etape5_outlier_simulation.json"
# Fixed and public on purpose: only used to group the simulated events by card.
SIMULATION_SALT = "payflow-simulation-salt-not-the-platform-salt"
# 2026-12-17T00:00:00Z: fixed start of the simulated clock (deterministic output).
START_MS = 1_797_465_600_000


@dataclass(frozen=True)
class SimulationParameters:
    seed: int = 20261220
    rate: float = 1.0          # events per simulated second
    pool_size: int = 300       # customers: each pays about every pool/rate = 300 s
    duration_s: int = 6 * 3600  # simulated time: ~72 events per card
    fraud_rate: float = 0.02
    anomaly_rate: float = 0.03


def _silver_valid(record: dict[str, Any], arrival_ms: int, silver: SilverRules) -> bool:
    """Same decision as the Silver rules (classification.rule_reasons) for a decoded
    generator event: closed lists, amount > 0, merchant present, not in the future."""
    allowed = silver.allowed_values
    try:
        amount = Decimal(record["amount"])
    except (InvalidOperation, TypeError):
        return False
    return (
        amount.is_finite() and amount > silver.amount_min_exclusive
        and record["currency"] in allowed["currency"]
        and record["country"] in allowed["country"]
        and record["channel"] in allowed["channel"]
        and record["status"] in allowed["status"]
        and record["merchant_id"] is not None
        and record["event_time"] <= arrival_ms + silver.future_tolerance_minutes * 60_000
    )


def _engine_tx(record: dict[str, Any], arrival_ms: int, offset: int) -> dict[str, Any]:
    # The record dict belongs to the generator (it keeps normal events to duplicate
    # them later): it is read, never modified.
    return {
        "transaction_id": record["transaction_id"],
        "card_token": pan_token(record["card_pan"], SIMULATION_SALT),
        "customer_id": record["customer_id"],
        "event_time_us": record["event_time"] * 1000,
        "kafka_timestamp_us": arrival_ms * 1000,
        "kafka_partition": 0,      # one partition: offset order = emission order
        "kafka_offset": offset,
        "channel": record["channel"],
        "city": record["city"],
        "amount": record["amount"],
        "currency": record["currency"],
    }


def generate(params: SimulationParameters, silver: SilverRules):
    """(engine transactions in emission order, labels of the first occurrences, counts)."""
    from generator.scenarios import TransactionGenerator  # host only (repository root)

    gen = TransactionGenerator(seed=params.seed, rate=params.rate, fraud_rate=params.fraud_rate,
                               anomaly_rate=params.anomaly_rate, pool_size=params.pool_size)
    period_ms = 1000.0 / params.rate
    total = int(params.duration_s * params.rate)
    emitted = [(START_MS + int(i * period_ms), gen.next_event(START_MS + int(i * period_ms))) for i in range(total)]
    end_ms = START_MS + int(total * period_ms)
    emitted += [(end_ms + i, record) for i, record in enumerate(gen.drain(end_ms))]

    txs, labels, counts = [], {}, Counter(generated=len(emitted))
    for offset, (arrival_ms, record) in enumerate(emitted):
        if not _silver_valid(record, arrival_ms, silver):
            counts["rejected_like_silver"] += 1
            continue
        txs.append(_engine_tx(record, arrival_ms, offset))
        # First occurrence only (Silver keeps the first one; the copies are DUPLICATE).
        labels.setdefault(record["transaction_id"], record["fraud_type_injected"])
    counts["valid_with_duplicates"] = len(txs)
    counts["valid_unique"] = len(labels)
    return txs, labels, counts


def _outlier_on_log_amounts(cards: dict[str, list[dict]], labels: dict[str, str | None], rules: FraudRules,
                            detectable_ids: set) -> dict[str, Any]:
    """COMPARISON ONLY, not the engine (the rule of the data model is z > 3 on the amount
    in MAD). Same rule otherwise: >= min_history past transactions, sample std > 0,
    z > threshold, an alerted transaction stays out of the profile, same duplicate
    filter (last N ids), but z is computed on log(amount in MAD). Generated amounts are
    log-normal, so their logarithm is normal: the case a z-score is made for."""
    alerted = set()
    for txs in cards.values():
        recent: list[str] = []
        n, mean, m2 = 0, 0.0, 0.0
        for tx in sorted(txs, key=lambda t: (t["kafka_partition"], t["kafka_offset"])):
            tid = tx["transaction_id"]
            if tid in recent:
                continue
            recent = (recent + [tid])[-rules.recent_transaction_ids:]
            x = math.log(amount_mad(tx, rules))  # amount > 0 for every Silver-valid transaction
            is_alert = False
            if n >= rules.outlier_min_history:
                std = math.sqrt(m2 / (n - 1))
                is_alert = std > 0 and (x - mean) / std > rules.outlier_z_threshold
            if is_alert:
                alerted.add(tid)
            else:
                n += 1
                delta = x - mean
                mean += delta / n
                m2 += delta * (x - mean)
    m = rule_metrics(AMOUNT_OUTLIER, alerted, labels, detectable_ids)
    return {"note": "comparison only: the engine computes z on the amount in MAD (data model)",
            "alerted": m.alerted, "fp": m.fp, "detectable": m.detectable, "detectable_alerted": m.detectable_alerted,
            "recall_detectable": m.recall_detectable, "precision": m.precision, "recall_raw": m.recall_raw}


def simulate(params: SimulationParameters | None = None, rules: FraudRules | None = None) -> dict[str, Any]:
    params = params or SimulationParameters()
    silver = load_silver_rules()
    rules = rules or load_fraud_rules(silver_rules=silver)
    txs, labels, counts = generate(params, silver)

    cards: dict[str, list[dict]] = defaultdict(list)
    for tx in txs:
        cards[tx["card_token"]].append(tx)

    def run(engine_rules: FraudRules, stats: Counter) -> list:
        found = []
        for card_txs in cards.values():
            card_alerts, _ = process_card(None, card_txs, engine_rules, stats)
            found.extend(card_alerts)
        return found

    stats: Counter = Counter()
    alerts = run(rules, stats)
    detectable = _detectable(cards, labels, rules)
    # GEO with the other setting of update_position_on_alert (only GEO depends on it).
    geo_variants = {}
    for flag in (False, True):
        variant = alerts if flag == rules.geo_update_position_on_alert else run(replace(rules, geo_update_position_on_alert=flag), Counter())
        alerted = {a.transaction_id for a in variant if a.rule == GEO_IMPOSSIBLE}
        m = rule_metrics(GEO_IMPOSSIBLE, alerted, labels, detectable[GEO_IMPOSSIBLE])
        geo_variants[f"update_position_on_alert={str(flag).lower()}"] = {
            "alerted": m.alerted, "fp": m.fp, "detectable": m.detectable, "detectable_alerted": m.detectable_alerted}
    history = sorted(len({t["transaction_id"] for t in v}) for v in cards.values())
    per_rule = {}
    for rule in RULES:
        alerted = {a.transaction_id for a in alerts if a.rule == rule}
        per_rule[rule] = rule_metrics(rule, alerted, labels, detectable[rule]).as_dict()
    z_alerted = sorted(a.metric_value for a in alerts if a.rule == AMOUNT_OUTLIER and labels[a.transaction_id] is None)
    missed = sorted(detectable[AMOUNT_OUTLIER] - {a.transaction_id for a in alerts if a.rule == AMOUNT_OUTLIER})

    return {
        "parameters": asdict(params),
        "clock": "simulated (no waiting), start 2026-12-17T00:00:00Z, one event every 1/rate s",
        "card_key": "pan_token with a fixed simulation salt, in memory only (no PAN written)",
        "events": dict(counts),
        "engine": {"processed": stats["processed"], "duplicates_ignored": stats["duplicates_ignored"],
                   "geo_unknown_city": stats["geo_unknown_city"]},
        "cards": len(cards),
        "unique_tx_per_card": {"min": history[0], "p50": history[len(history) // 2], "max": history[-1]},
        "amount_outlier_not_detectable": dict(detectable["_reasons"]),
        "amount_outlier_detectable_missed": len(missed),
        "amount_outlier_false_positive_z": {
            "count": len(z_alerted),
            "min": round(z_alerted[0], 3) if z_alerted else None,
            "max": round(z_alerted[-1], 3) if z_alerted else None,
        },
        "rules": per_rule,
        "geo_update_position_on_alert": {"configured": rules.geo_update_position_on_alert, **geo_variants},
        "amount_outlier_log_amount_variant": _outlier_on_log_amounts(cards, labels, rules, detectable[AMOUNT_OUTLIER]),
    }


def _pct(value: float | None) -> str:
    return "n/a" if value is None or (isinstance(value, float) and math.isnan(value)) else f"{100 * value:.1f} %"


def main() -> int:
    result = simulate()
    PROOF_FILE.parent.mkdir(parents=True, exist_ok=True)
    PROOF_FILE.write_text(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=True) + "\n", encoding="utf-8")
    print(f"simulation: {result['events']['generated']} events, {result['cards']} cards, "
          f"unique tx per card p50 {result['unique_tx_per_card']['p50']}")
    for rule, m in result["rules"].items():
        print(f"  {rule:<15} alerted={m['alerted']:>4} labelled={m['labelled']:>4} detectable={m['detectable']:>4} "
              f"recall_detectable={_pct(m['recall_detectable'])} precision={_pct(m['precision'])} "
              f"recall_raw={_pct(m['recall_raw'])}")
    log_variant = result["amount_outlier_log_amount_variant"]
    print(f"  comparison only, AMOUNT_OUTLIER on log(amount MAD): alerted={log_variant['alerted']} fp={log_variant['fp']} "
          f"recall_detectable={_pct(log_variant['recall_detectable'])} precision={_pct(log_variant['precision'])}")
    geo = result["geo_update_position_on_alert"]
    print(f"  GEO update_position_on_alert: false fp={geo['update_position_on_alert=false']['fp']}, "
          f"true fp={geo['update_position_on_alert=true']['fp']} (configured: {str(geo['configured']).lower()})")
    print(f"proof: {PROOF_FILE}")
    ok = result["rules"][AMOUNT_OUTLIER]["recall_detectable"] == 1.0
    print("AMOUNT_OUTLIER recall on detectable = 100 %: " + ("OK" if ok else "FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
