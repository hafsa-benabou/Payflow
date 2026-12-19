"""`.\\pf.ps1 reconcile`: conservation law of the Silver classification.

Every Bronze row (key = kafka topic-partition-offset) is in EXACTLY ONE of
    silver/transactions | quarantine/transactions_rejected | quarantine/transactions_duplicates

Checks (each one lists its first 20 faulty keys):
    count               count(Bronze) = valid + rejected + duplicates
    no_null_key[t]      no null key in table t (Bronze included)
    unique_key[t]       no key twice in table t
    disjoint[a,b]       no key in two tables
    missing_in_tables   anti-join Bronze -> union of the 3 tables: nothing lost
    unknown_in_bronze   anti-join union of the 3 tables -> Bronze: nothing invented
    duplicate_of_valid  every duplicate_of is a key of silver/transactions

Only the keys are read (one string column per table, ~70 000 values): Python sets
are enough. The functions below are pure (unit-tested in tests/quality).
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from itertools import combinations

import pandas as pd

from payflow.common import settings

SAMPLE = 20
OUTPUT_TABLES = ("silver.transactions", "quarantine.transactions_rejected", "quarantine.transactions_duplicates")
PROOF_FILE = settings.PROOFS_DIR / "etape4_conservation.json"


@dataclass
class Verdict:
    name: str
    ok: bool
    count: int
    sample: list = field(default_factory=list)


def _sample(values) -> list:
    return sorted(str(v) for v in values)[:SAMPLE]


def key_checks(name: str, keys: pd.Series) -> list[Verdict]:
    nulls = keys[keys.isna()]
    counted = keys.dropna().value_counts()
    twice = counted[counted > 1]
    return [
        Verdict(f"no_null_key[{name}]", nulls.empty, int(len(nulls)), _sample(nulls.index)),  # row positions
        Verdict(f"unique_key[{name}]", twice.empty, int(len(twice)), _sample(twice.index)),
    ]


def check_conservation(bronze: pd.Series, outputs: dict[str, pd.Series], duplicate_of: pd.Series,
                       valid_table: str = "silver.transactions") -> list[Verdict]:
    """bronze: Bronze keys; outputs: table -> keys; duplicate_of: the duplicate_of
    column of the duplicates table (keys of the VALID rows they copy)."""
    verdicts = key_checks("bronze.transactions", bronze)
    for name, keys in outputs.items():
        verdicts += key_checks(name, keys)

    total = sum(len(keys) for keys in outputs.values())
    verdicts.append(Verdict("count", len(bronze) == total, total - len(bronze)))

    sets = {name: set(keys.dropna()) for name, keys in outputs.items()}
    for (a, set_a), (b, set_b) in combinations(sets.items(), 2):
        common = set_a & set_b
        verdicts.append(Verdict(f"disjoint[{a},{b}]", not common, len(common), _sample(common)))

    bronze_set = set(bronze.dropna())
    union = set().union(*sets.values()) if sets else set()
    lost = bronze_set - union
    invented = union - bronze_set
    verdicts.append(Verdict("missing_in_tables", not lost, len(lost), _sample(lost)))
    verdicts.append(Verdict("unknown_in_bronze", not invented, len(invented), _sample(invented)))

    valid = sets.get(valid_table, set())
    orphans = duplicate_of[~duplicate_of.isin(valid) | duplicate_of.isna()]
    verdicts.append(Verdict("duplicate_of_valid", orphans.empty, int(len(orphans)),
                            _sample(orphans.fillna("<null>"))))
    return verdicts


def main() -> int:
    from payflow.quality import frames, lake_io

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    print("PayFlow - etape 4 - reconciliation Bronze = Silver + quarantaine")
    bronze = lake_io.read_table("bronze.transactions", settings.BRONZE_TRANSACTIONS,
                                ["kafka_topic", "kafka_partition", "kafka_offset"])
    bronze_keys = frames.bronze_record_ids(bronze.frame)
    versions = {"bronze.transactions": bronze.version}
    outputs, duplicate_of = {}, pd.Series([], dtype="object")
    paths = {"silver.transactions": settings.SILVER_TRANSACTIONS,
             "quarantine.transactions_rejected": settings.QUARANTINE_REJECTED,
             "quarantine.transactions_duplicates": settings.QUARANTINE_DUPLICATES}
    for name, path in paths.items():
        columns = ["bronze_record_id"] + (["duplicate_of"] if name.endswith("duplicates") else [])
        table = lake_io.read_table(name, path, columns)
        versions[name] = table.version
        outputs[name] = table.frame["bronze_record_id"]
        if name.endswith("duplicates"):
            duplicate_of = table.frame["duplicate_of"]

    verdicts = check_conservation(bronze_keys, outputs, duplicate_of)
    ok = all(v.ok for v in verdicts)
    counts = {"bronze.transactions": int(len(bronze_keys)), **{n: int(len(k)) for n, k in outputs.items()}}
    total = sum(counts[n] for n in OUTPUT_TABLES)

    print(f"{'table':<36} {'rows':>8}  Delta version")
    for name, rows in counts.items():
        print(f"{name:<36} {rows:>8}  {versions[name]}")
    print(f"{'valid + rejected + duplicates':<36} {total:>8}  (= bronze: {'yes' if total == counts['bronze.transactions'] else 'NO'})")
    print()
    for v in verdicts:
        print(f"  {'OK    ' if v.ok else 'FAILED'} {v.name:<72} {v.count}")
        if not v.ok and v.sample:
            print(f"         first keys: {', '.join(v.sample)}")

    duration = time.monotonic() - t0
    peak = lake_io.log_peak("reconcile")
    proof = {
        "generated_at": started.isoformat(),
        "duration_s": round(duration, 1),
        "peak_rss_mib": round(peak),
        "law": "each Bronze key is in exactly one of silver/transactions, quarantine/transactions_rejected, "
               "quarantine/transactions_duplicates",
        "delta_versions_read": versions,
        "counts": counts,
        "valid_plus_rejected_plus_duplicates": total,
        "result": "OK" if ok else "FAILED",
        "checks": [asdict(v) for v in verdicts],
    }
    PROOF_FILE.parent.mkdir(parents=True, exist_ok=True)
    PROOF_FILE.write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")
    print(f"proof: {PROOF_FILE}")
    print(f"duration: {duration:.1f} s")
    print("RESULT: OK - conservation law holds" if ok else "RESULT: FAILED - conservation law broken")
    return 0 if ok else 1


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see lake_io.exit_process
    # (code 139 during the interpreter shutdown, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
