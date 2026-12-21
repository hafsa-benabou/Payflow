"""Precision / recall of one rule against the injected labels (evaluation helpers).

A ratio with an empty denominator is None ("non evaluable"), never 0 nor 1: a rule
that had nothing to detect has no recall (step 5: AMOUNT_OUTLIER on the lake).
Definitions (per rule R, over the evaluated transactions):
    alerted              transactions alerted by R (unique transaction_id)
    tp                   alerted AND labelled fraud (any type)
    tp_right_type        alerted AND labelled R
    fp                   alerted AND not labelled fraud
    fn                   labelled R AND not alerted by R
    precision            tp / alerted
    precision_right_type tp_right_type / alerted
    recall_raw           tp_right_type / labelled R
    recall_detectable    detectable alerted / detectable (detectable: subset of labelled R
                         that the rule can see by construction, see detectable_by_construction)
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from typing import Any, Iterable, Mapping

from payflow.fraud.alert import AMOUNT_OUTLIER, GEO_IMPOSSIBLE, RULES, VELOCITY
from payflow.fraud.config import FraudRules


def ratio(numerator: int, denominator: int) -> float | None:
    return None if denominator == 0 else numerator / denominator


@dataclass(frozen=True)
class RuleMetrics:
    rule: str
    alerted: int
    tp: int
    tp_right_type: int
    fp: int
    labelled: int
    fn: int
    detectable: int
    detectable_alerted: int
    precision: float | None
    precision_right_type: float | None
    recall_raw: float | None
    recall_detectable: float | None

    def as_dict(self) -> dict:
        return asdict(self)


def rule_metrics(
    rule: str,
    alerted_ids: Iterable[str],
    labels: Mapping[str, str | None],
    detectable_ids: Iterable[str],
) -> RuleMetrics:
    """labels: transaction_id -> injected fraud type (None = not a fraud), for EVERY
    evaluated transaction. An alerted id absent from labels is an error of the caller
    (the evaluation checks first that every alerted transaction is Silver-valid)."""
    alerted = set(alerted_ids)
    unknown = alerted - labels.keys()
    if unknown:
        raise ValueError(f"{len(unknown)} alerted transaction(s) are not in the evaluated set")
    labelled = {tx for tx, label in labels.items() if label == rule}
    detectable = set(detectable_ids)
    if not detectable <= labelled:
        raise ValueError("detectable transactions must be labelled with the rule")
    tp = {tx for tx in alerted if labels[tx] is not None}
    right = alerted & labelled
    return RuleMetrics(
        rule=rule,
        alerted=len(alerted),
        tp=len(tp),
        tp_right_type=len(right),
        fp=len(alerted) - len(tp),
        labelled=len(labelled),
        fn=len(labelled - alerted),
        detectable=len(detectable),
        detectable_alerted=len(detectable & alerted),
        precision=ratio(len(tp), len(alerted)),
        precision_right_type=ratio(len(right), len(alerted)),
        recall_raw=ratio(len(right), len(labelled)),
        recall_detectable=ratio(len(detectable & alerted), len(detectable)),
    )


def detectable_by_construction(cards: Mapping[str, list[Mapping[str, Any]]], labels: Mapping[str, str | None],
                               rules: FraudRules) -> dict[str, Any]:
    """Detectable fraud by construction, computed from the data and the labels only
    (never from the engine's alerts). cards: card_token -> its transactions in
    canonical order (keys of rules.TX_FIELDS); labels: transaction_id -> fraud type.
      VELOCITY        >= min_count unique tx of the card in [t - window, t], canonical order;
      AMOUNT_OUTLIER  >= min_history earlier unique tx of the card AND no earlier
                      AMOUNT_OUTLIER of the card injected before it had that history
                      (such an outlier could not be alerted, it sits in the profile and
                      widens it: "profil pollue");
      GEO_IMPOSSIBLE  card-present tx with an earlier card-present tx of the card.
    Returns {rule: set of transaction_ids, "_reasons": Counter of the AMOUNT_OUTLIER
    reasons history_lt_min / profile_polluted}. Shared by the simulation (fraud-sim)
    and the evaluation of a streaming run (fraud-eval).
    """
    out: dict[str, Any] = {rule: set() for rule in RULES}
    reasons = Counter()
    window = rules.velocity_window_us
    for txs in cards.values():
        seen, history, polluted = set(), [], False
        physical_before = False
        for tx in txs:  # already in canonical order
            tid = tx["transaction_id"]
            if tid in seen:
                continue
            seen.add(tid)
            label = labels[tid]
            t = tx["event_time_us"]
            if label == VELOCITY:
                if sum(1 for h in history + [tx] if t - window <= h["event_time_us"] <= t) >= rules.velocity_min_count:
                    out[VELOCITY].add(tid)
            elif label == AMOUNT_OUTLIER:
                if len(history) < rules.outlier_min_history:
                    reasons["history_lt_min"] += 1
                    polluted = True
                elif polluted:
                    reasons["profile_polluted"] += 1
                else:
                    out[AMOUNT_OUTLIER].add(tid)
            elif label == GEO_IMPOSSIBLE and physical_before and tx["channel"] in rules.geo_channels:
                out[GEO_IMPOSSIBLE].add(tid)
            if tx["channel"] in rules.geo_channels:
                physical_before = True
            history.append(tx)
    out["_reasons"] = reasons
    return out


def duplicate_count(alert_ids: Iterable[str]) -> int:
    """Number of extra copies (at-least-once sink): 0 when every alert_id is unique."""
    counts = Counter(alert_ids)
    return sum(c - 1 for c in counts.values() if c > 1)
