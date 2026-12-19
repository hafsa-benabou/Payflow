"""`.\\pf.ps1 quality-rates`: what the generator injected vs what Silver decided.

Ground truth per Bronze row (labels written by the generator, step 2):
    POISON         Kafka key 'poison' (the producer's undecodable messages)
    <anomaly>      anomaly_type_injected (NON_POSITIVE_AMOUNT, INVALID_CURRENCY,
                   INVALID_COUNTRY, MISSING_MERCHANT, FUTURE_TIMESTAMP, DUPLICATE,
                   LATE_EVENT)
    NONE           no anomaly (normal payments and injected frauds: a fraud is a
                   VALID transaction, detected in step 5, not here)
Actual outcome per Bronze row (the three tables of the conservation law):
    VALID | DUPLICATE | the rejection reasons joined by '+' | MISSING (in no table)

Report: confusion matrix (type x outcome), recall per type, precision per
detector, every false positive with its key, expected vs measured rates.
Criteria (exit 1 if one fails):
    recall = 100 % for each type meant to be rejected or deduplicated
    false positives = 0 (each one is listed with its key)
    |measured - expected| <= 0.1 point, for the rejections and the duplicates
    poison detected = poison in Bronze, and = poison emitted when that count is
    known (the producer prints it, it is not persisted: --poison-emitted)
"""

from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pandas as pd

from payflow.common import settings

POISON = "POISON"
NONE = "NONE"
VALID = "VALID"
DUPLICATE = "DUPLICATE"
MISSING = "MISSING"
POISON_KEY = "poison"
# Expected outcome (detector) of each injected type.
EXPECTED = {
    NONE: VALID,
    "LATE_EVENT": VALID,  # late but valid: must NOT be rejected
    "NON_POSITIVE_AMOUNT": "AMOUNT_NOT_POSITIVE",
    "INVALID_CURRENCY": "CURRENCY_NOT_ALLOWED",
    "INVALID_COUNTRY": "COUNTRY_NOT_ALLOWED",
    "MISSING_MERCHANT": "MERCHANT_MISSING",
    "FUTURE_TIMESTAMP": "EVENT_TIME_IN_FUTURE",
    DUPLICATE: DUPLICATE,
    POISON: "DECODE_ERROR",
}
REJECTABLE = tuple(t for t, d in EXPECTED.items() if d not in (VALID, DUPLICATE))
MAX_GAP_POINTS = 0.1
MD_FILE = settings.PROOFS_DIR / "etape4_rejection_rates.md"
JSON_FILE = settings.PROOFS_DIR / "etape4_rejection_rates.json"


def injected_types(kafka_key: pd.Series, anomaly: pd.Series) -> pd.Series:
    """Ground-truth type of each Bronze row."""
    labels = anomaly.astype(object).where(anomaly.notna(), NONE)
    return labels.where(kafka_key.astype(object) != POISON_KEY, POISON).astype(str)


def outcomes(keys: pd.Series, valid: set, duplicates: set, reasons: dict[str, list[str]]) -> pd.Series:
    """Actual outcome of each Bronze key."""
    def one(key: str) -> str:
        if key in valid:
            return VALID
        if key in duplicates:
            return DUPLICATE
        if key in reasons:
            return "+".join(reasons[key]) if reasons[key] else "REJECTED_WITHOUT_REASON"
        return MISSING
    return keys.map(one)


def detectors_of(outcome: str) -> set[str]:
    """Detectors that fired for one outcome ('A+B' fired A and B)."""
    return set(outcome.split("+"))


@dataclass
class RateReport:
    total: int
    matrix: dict[str, dict[str, int]]
    recall: dict[str, float | None]
    precision: dict[str, float | None]
    false_positives: list[dict]
    false_negatives: list[dict]
    rates: dict[str, dict[str, float]]
    poison: dict[str, int | None]
    criteria: list[dict] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c["ok"] is not False for c in self.criteria)


def compute(keys: pd.Series, types: pd.Series, actual: pd.Series, rejected_count: int, duplicate_count: int,
            poison_emitted: int | None = None) -> RateReport:
    total = int(len(keys))
    matrix: dict[str, dict[str, int]] = {}
    for (t, o), n in Counter(zip(types, actual)).items():
        matrix.setdefault(t, {})[o] = int(n)

    fired = actual.map(detectors_of)
    expected = types.map(EXPECTED)
    recall, precision = {}, {}
    for t, detector in EXPECTED.items():
        rows = types == t
        n = int(rows.sum())
        hit = int((fired[rows].map(lambda f, d=detector: d in f)).sum()) if n else 0
        recall[t] = (hit / n) if n else None
    detectors = sorted({d for f in fired for d in f} | {d for d in EXPECTED.values()})
    for d in detectors:
        if d == MISSING:
            continue
        fired_d = fired.map(lambda f, d=d: d in f)
        n = int(fired_d.sum())
        good = int((fired_d & (expected == d)).sum())
        precision[d] = (good / n) if n else None

    false_positives, false_negatives = [], []
    for key, t, o, e, f in zip(keys, types, actual, expected, fired):
        e = None if pd.isna(e) else e  # unknown injected type: every detector that fired is unexpected
        # False positive: a detector fired that this type does not expect (also on a row
        # whose expected detector fired too, e.g. CURRENCY + an extra COUNTRY), or the
        # row is in no table (MISSING). False negative: the expected detector did not fire.
        extra = sorted(d for d in f if d not in (VALID, e))
        item = {"bronze_record_id": key, "injected_type": t, "expected": e, "actual": o}
        if extra:
            false_positives.append({**item, "unexpected_detectors": extra})
        if e is not None and e != VALID and e not in f:
            false_negatives.append(item)

    expected_rejected = int(types.isin(REJECTABLE).sum())
    expected_duplicates = int((types == DUPLICATE).sum())
    rates = {
        "rejection": _rate(expected_rejected, rejected_count, total),
        "duplicate": _rate(expected_duplicates, duplicate_count, total),
    }
    poison_in_bronze = int((types == POISON).sum())
    poison_detected = int(((types == POISON) & fired.map(lambda f: "DECODE_ERROR" in f)).sum())
    poison = {"emitted": poison_emitted, "in_bronze": poison_in_bronze, "detected": poison_detected}

    report = RateReport(total, matrix, recall, precision, false_positives, false_negatives, rates, poison)
    for t in (*REJECTABLE, DUPLICATE):
        r = recall[t]
        report.criteria.append({"name": f"recall[{t}] = 100 %", "value": r,
                                "ok": None if r is None else r == 1.0})
    report.criteria.append({"name": "false positives = 0", "value": len(false_positives),
                            "ok": not false_positives})
    for kind, rate in rates.items():
        report.criteria.append({"name": f"|measured - expected| {kind} rate <= {MAX_GAP_POINTS} point",
                                "value": rate["gap_points"], "ok": abs(rate["gap_points"]) <= MAX_GAP_POINTS})
    report.criteria.append({"name": "poison detected = poison in Bronze", "value": poison_detected,
                            "ok": poison_detected == poison_in_bronze})
    report.criteria.append({"name": "poison detected = poison emitted", "value": poison_emitted,
                            "ok": None if poison_emitted is None else poison_detected == poison_emitted})
    return report


def _rate(expected: int, measured: int, total: int) -> dict[str, float]:
    exp = 100.0 * expected / total if total else 0.0
    mea = 100.0 * measured / total if total else 0.0
    return {"expected_rows": expected, "measured_rows": measured, "expected_pct": round(exp, 4),
            "measured_pct": round(mea, 4), "gap_points": round(mea - exp, 4)}


def _pct(value: float | None) -> str:
    return "n/a" if value is None else f"{100 * value:.2f} %"


def _verdict(ok) -> str:
    return "not checked" if ok is None else ("OK" if ok else "FAILED")


def print_report(report: RateReport) -> None:
    columns = sorted({o for row in report.matrix.values() for o in row},
                     key=lambda o: (o != VALID, o != DUPLICATE, o))
    order = [t for t in EXPECTED if t in report.matrix] + sorted(set(report.matrix) - set(EXPECTED))
    print(f"Bronze rows: {report.total}")
    print("Confusion matrix (injected type x actual outcome):")
    head = f"  {'injected type':<22}" + "".join(f"{c[:22]:>23}" for c in columns)
    print(head)
    for t in order:
        print(f"  {t:<22}" + "".join(f"{report.matrix[t].get(c, 0):>23}" for c in columns))
    print("Recall per injected type (expected detector):")
    for t, r in report.recall.items():
        print(f"  {t:<22} -> {EXPECTED[t]:<22} {_pct(r)}")
    print("Precision per detector:")
    for d, p in report.precision.items():
        print(f"  {d:<22} {_pct(p)}")
    print(f"False positives: {len(report.false_positives)}")
    for item in report.false_positives:
        print(f"  {item['bronze_record_id']}: injected {item['injected_type']}, expected {item['expected']}, "
              f"got {item['actual']}")
    print(f"False negatives: {len(report.false_negatives)}")
    for item in report.false_negatives[:50]:
        print(f"  {item['bronze_record_id']}: injected {item['injected_type']}, expected {item['expected']}, "
              f"got {item['actual']}")
    print("Rates (share of the Bronze rows):")
    for kind, rate in report.rates.items():
        print(f"  {kind:<10} expected {rate['expected_pct']:.4f} % ({rate['expected_rows']} rows) | measured "
              f"{rate['measured_pct']:.4f} % ({rate['measured_rows']} rows) | gap {rate['gap_points']:+.4f} point")
    p = report.poison
    print(f"Poison: emitted {p['emitted'] if p['emitted'] is not None else 'unknown (not persisted)'} | "
          f"in Bronze {p['in_bronze']} | detected (DECODE_ERROR) {p['detected']}")
    print("Criteria:")
    for c in report.criteria:
        print(f"  {_verdict(c['ok']):<11} {c['name']} (value: {c['value']})")


def write_markdown(report: RateReport, versions: dict[str, int], started: datetime) -> None:
    columns = sorted({o for row in report.matrix.values() for o in row},
                     key=lambda o: (o != VALID, o != DUPLICATE, o))
    order = [t for t in EXPECTED if t in report.matrix] + sorted(set(report.matrix) - set(EXPECTED))
    lines = [
        "# Étape 4 — taux de rejet et matrice de confusion",
        "",
        f"Généré par `.\\pf.ps1 quality-rates` le {started.strftime('%Y-%m-%d %H:%M:%S')} UTC.",
        "Versions Delta lues : " + ", ".join(f"`{t}` v{v}" for t, v in versions.items()) + ".",
        "",
        f"Lignes Bronze : **{report.total}**.",
        "",
        "## Matrice de confusion (type injecté × résultat réel)",
        "",
        "| type injecté | " + " | ".join(columns) + " |",
        "|---|" + "---:|" * len(columns),
    ]
    for t in order:
        lines.append(f"| {t} | " + " | ".join(str(report.matrix[t].get(c, 0)) for c in columns) + " |")
    lines += ["", "## Rappel par type injecté", "", "| type | détecteur attendu | rappel |", "|---|---|---:|"]
    lines += [f"| {t} | {EXPECTED[t]} | {_pct(r)} |" for t, r in report.recall.items()]
    lines += ["", "## Précision par détecteur", "", "| détecteur | précision |", "|---|---:|"]
    lines += [f"| {d} | {_pct(p)} |" for d, p in report.precision.items()]
    lines += ["", f"## Faux positifs : {len(report.false_positives)}", ""]
    lines += [f"- `{i['bronze_record_id']}` : injecté {i['injected_type']}, attendu {i['expected']}, obtenu {i['actual']}"
              for i in report.false_positives] or ["Aucun."]
    lines += ["", f"## Faux négatifs : {len(report.false_negatives)}", ""]
    lines += [f"- `{i['bronze_record_id']}` : injecté {i['injected_type']}, attendu {i['expected']}, obtenu {i['actual']}"
              for i in report.false_negatives] or ["Aucun."]
    lines += ["", "## Taux attendus et mesurés", "",
              "| taux | attendu | mesuré | écart (point) |", "|---|---:|---:|---:|"]
    for kind, rate in report.rates.items():
        label = "rejet (quarantaine rejected)" if kind == "rejection" else "doublons (quarantaine duplicates)"
        lines.append(f"| {label} | {rate['expected_pct']:.4f} % ({rate['expected_rows']}) | "
                     f"{rate['measured_pct']:.4f} % ({rate['measured_rows']}) | {rate['gap_points']:+.4f} |")
    p = report.poison
    emitted = p["emitted"] if p["emitted"] is not None else "inconnu (non persisté)"
    lines += ["", "Taux de rejet attendu = (anomalies injectées destinées au rejet + poison) / Bronze ; "
              "taux mesuré = lignes de quarantine/transactions_rejected / Bronze.",
              "", f"Poison : émis {emitted} (compteur console du producteur), présents dans Bronze {p['in_bronze']}, "
              f"détectés (DECODE_ERROR) {p['detected']}.",
              "", "## Critères", "", "| critère | valeur | verdict |", "|---|---:|---|"]
    verdicts = {None: "non vérifiable", True: "OK", False: "ÉCHEC"}
    lines += [f"| {c['name']} | {c['value']} | {verdicts[c['ok']]} |" for c in report.criteria]
    lines += ["", f"**Résultat : {'OK' if report.ok else 'ÉCHEC'}**", ""]
    MD_FILE.parent.mkdir(parents=True, exist_ok=True)
    MD_FILE.write_text("\n".join(lines), encoding="utf-8")


def main(argv=None) -> int:
    from payflow.quality import frames, lake_io

    parser = argparse.ArgumentParser(description="PayFlow - rejection rates and confusion matrix")
    parser.add_argument("--poison-emitted", type=int, default=None,
                        help="poison messages emitted, from the producer console summary (not persisted)")
    args = parser.parse_args(argv)

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    print("PayFlow - etape 4 - taux de rejet et matrice de confusion")
    bronze = lake_io.read_table("bronze.transactions", settings.BRONZE_TRANSACTIONS,
                                ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_key", "anomaly_type_injected"])
    keys = frames.bronze_record_ids(bronze.frame)
    types = injected_types(bronze.frame["kafka_key"], bronze.frame["anomaly_type_injected"])
    versions = {"bronze.transactions": bronze.version}
    silver = lake_io.read_table("silver.transactions", settings.SILVER_TRANSACTIONS, ["bronze_record_id"])
    rejected = lake_io.read_table("quarantine.transactions_rejected", settings.QUARANTINE_REJECTED,
                                  ["bronze_record_id", "rejection_reasons"])
    duplicates = lake_io.read_table("quarantine.transactions_duplicates", settings.QUARANTINE_DUPLICATES,
                                    ["bronze_record_id"])
    for t in (silver, rejected, duplicates):
        versions[t.name] = t.version
    reasons = {k: [] if r is None else sorted(str(x) for x in r)
               for k, r in zip(rejected.frame["bronze_record_id"], rejected.frame["rejection_reasons"])}
    actual = outcomes(keys, set(silver.frame["bronze_record_id"]), set(duplicates.frame["bronze_record_id"]), reasons)
    report = compute(keys, types, actual, len(rejected.frame), len(duplicates.frame), args.poison_emitted)

    print_report(report)
    write_markdown(report, versions, started)
    payload = {
        "generated_at": started.isoformat(), "delta_versions_read": versions, "bronze_rows": report.total,
        "expected_detector": EXPECTED, "matrix": report.matrix, "recall": report.recall,
        "precision": report.precision, "false_positives": report.false_positives,
        "false_negatives": report.false_negatives, "rates": report.rates, "poison": report.poison,
        "criteria": report.criteria, "result": "OK" if report.ok else "FAILED",
    }
    JSON_FILE.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    duration = time.monotonic() - t0
    lake_io.log_peak("quality-rates")
    print(f"proofs: {MD_FILE} and {JSON_FILE}")
    print(f"duration: {duration:.1f} s")
    print("RESULT: OK - every criterion holds" if report.ok else "RESULT: FAILED - see the criteria above")
    return 0 if report.ok else 1


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see lake_io.exit_process
    # (code 139 during the interpreter shutdown, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
