"""`.\\pf.ps1 quality`: run the Great Expectations suites on the lake (delta-rs reads).

    python -m payflow.quality.run [--suite NAME ...] [--path SILVER_PATH]

    --suite   silver_transactions | quarantine_rejected | quarantine_duplicates
              (repeatable; default: the three suites)
    --path    read silver_transactions from this Delta table instead of
              s3a://silver/transactions (fault drill on a local copy in /tmp).
              With --path the versioned summary of docs/preuves is NOT written:
              it only describes the real lake.

Output:
    console                  one line per expectation: suite, name, success,
                             exceptions (failing rows), severity
    reports/quality/         full GX results (sanitized JSON), one file per run,
                             not versioned (.gitignore)
    docs/preuves/etape4_gx_summary.json
                             versioned summary with the Delta versions validated
Exit code: 1 if at least one CRITICAL expectation fails (the pipeline stops before
gold), 0 otherwise. Warnings never change the exit code.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from payflow.common import settings
from payflow.quality import frames, lake_io
from payflow.quality.params import load_params
from payflow.quality.suites import (DUPLICATES_READ, REJECTED_READ, SILVER_READ, SuiteRun,
                                    duplicates_suite, exceptions_of, new_context, rejected_suite, run_suite,
                                    silver_suite)

SUITES = ("silver_transactions", "quarantine_rejected", "quarantine_duplicates")
SUMMARY_FILE = settings.PROOFS_DIR / "etape4_gx_summary.json"


@dataclass
class Outcome:
    runs: list[SuiteRun] = field(default_factory=list)
    versions: dict[str, int] = field(default_factory=dict)
    uris: dict[str, str] = field(default_factory=dict)
    rows: dict[str, int] = field(default_factory=dict)

    @property
    def results(self):
        return [r for run in self.runs for r in run.results]

    @property
    def blocking(self):
        return [r for r in self.results if r.blocking]


def validate(selected: tuple[str, ...] = SUITES, silver_path: str | None = None) -> Outcome:
    """Read the tables of the selected suites, prepare the frames, run the suites."""
    params = load_params()
    outcome = Outcome()
    context = new_context()

    if "silver_transactions" in selected:
        # Bronze: the key and decode_status only (65k rows x 4 columns).
        bronze = lake_io.read_table("bronze.transactions", settings.BRONZE_TRANSACTIONS,
                                    ["kafka_topic", "kafka_partition", "kafka_offset", "decode_status"])
        outcome.versions["bronze.transactions"] = bronze.version
        outcome.uris["bronze.transactions"] = bronze.uri
        status = frames.decode_status_by_key(bronze.frame)
        del bronze

        silver = lake_io.read_table("silver.transactions", silver_path or settings.SILVER_TRANSACTIONS,
                                    SILVER_READ, with_strings=True)
        prepared = frames.prepare_silver(silver.frame, status)
        spec = silver_suite(prepared, params, silver.string_columns)
        outcome.versions["silver.transactions"] = silver.version
        outcome.uris["silver.transactions"] = silver.uri
        outcome.rows["silver.transactions"] = len(prepared)
        outcome.runs.append(run_suite(spec, context))
        del silver, prepared, spec, status

    if "quarantine_rejected" in selected:
        rejected = lake_io.read_table("quarantine.transactions_rejected", settings.QUARANTINE_REJECTED,
                                      REJECTED_READ, with_strings=True)
        prepared = frames.prepare_rejected(rejected.frame)
        spec = rejected_suite(prepared, frames.explode_reasons(prepared), params, rejected.string_columns)
        outcome.versions["quarantine.transactions_rejected"] = rejected.version
        outcome.uris["quarantine.transactions_rejected"] = rejected.uri
        outcome.rows["quarantine.transactions_rejected"] = len(prepared)
        outcome.runs.append(run_suite(spec, context))
        del rejected, prepared, spec

    if "quarantine_duplicates" in selected:
        duplicates = lake_io.read_table("quarantine.transactions_duplicates", settings.QUARANTINE_DUPLICATES,
                                        DUPLICATES_READ, with_strings=True)
        prepared = frames.prepare_duplicates(duplicates.frame)
        spec = duplicates_suite(prepared, duplicates.string_columns)
        outcome.versions["quarantine.transactions_duplicates"] = duplicates.version
        outcome.uris["quarantine.transactions_duplicates"] = duplicates.uri
        outcome.rows["quarantine.transactions_duplicates"] = len(prepared)
        outcome.runs.append(run_suite(spec, context))
        del duplicates, prepared, spec
    return outcome


def print_summary(outcome: Outcome) -> None:
    width = max([len(r.name) for r in outcome.results] + [40])
    print(f"{'suite':<22} {'expectation':<{width}} {'success':<8} {'exceptions':>10}  severity")
    print("-" * (22 + width + 34))
    for r in outcome.results:
        flag = "OK" if r.success else "FAILED"
        print(f"{r.suite:<22} {r.name:<{width}} {flag:<8} {exceptions_of(r):>10}  {r.severity}")
        if r.error:
            print(f"{'':<22}   error: {r.error[:200]}")
        elif not r.success and r.sample:
            print(f"{'':<22}   sample of failing values: {r.sample[:5]}")
    total = len(outcome.results)
    failed = [r for r in outcome.results if not r.success]
    print("-" * (22 + width + 34))
    print(f"expectations: {total} | failed: {len(failed)} | blocking (critical): {len(outcome.blocking)}")
    for table, version in outcome.versions.items():
        rows = outcome.rows.get(table)
        print(f"  {table:<36} Delta version {version}" + (f", {rows} rows validated" if rows is not None else ""))


def write_reports(outcome: Outcome, started: datetime, silver_path: str | None) -> str:
    settings.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = started.strftime("%Y%m%dT%H%M%SZ")
    tag = "fault_drill" if silver_path else "lake"
    report = settings.REPORTS_DIR / f"gx_{tag}_{stamp}.json"
    payload = {
        "started_at": started.isoformat(), "silver_path": silver_path, "versions": outcome.versions,
        "uris": outcome.uris, "rows": outcome.rows,
        "checks": [asdict(r) for r in outcome.results],
        "gx_results": [raw for run in outcome.runs for raw in run.raw],
    }
    report.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    return str(report)


def write_proof(outcome: Outcome, started: datetime, duration_s: float, peak_mib: float) -> None:
    import great_expectations as gx
    import deltalake

    summary = {
        "generated_at": started.isoformat(),
        "duration_s": round(duration_s, 1),
        "peak_rss_mib": round(peak_mib),
        "tools": {"great_expectations": gx.__version__, "deltalake": deltalake.__version__},
        "rules_file": "config/silver_rules.yaml",
        "delta_versions_validated": outcome.versions,
        "rows_validated": outcome.rows,
        "result": "FAILED" if outcome.blocking else "OK",
        "expectations": len(outcome.results),
        "failed": [r.name for r in outcome.results if not r.success],
        "blocking": [r.name for r in outcome.blocking],
        "checks": [{"suite": r.suite, "name": r.name, "type": r.expectation_type, "severity": r.severity,
                    "success": r.success, "exceptions": exceptions_of(r)} for r in outcome.results],
    }
    SUMMARY_FILE.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_FILE.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="PayFlow - Great Expectations suites on the lake")
    parser.add_argument("--suite", action="append", choices=SUITES, help="suite to run (repeatable)")
    parser.add_argument("--path", help="Delta table to read instead of s3a://silver/transactions")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    selected = tuple(args.suite) if args.suite else SUITES
    if args.path and "silver_transactions" not in selected:
        print("--path replaces silver/transactions: add --suite silver_transactions")
        return 2
    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    print(f"PayFlow - etape 4 - Great Expectations ({', '.join(selected)})"
          + (f" | silver read from {args.path}" if args.path else ""))
    outcome = validate(selected, args.path)
    print_summary(outcome)
    report = write_reports(outcome, started, args.path)
    print(f"full results (sanitized): {report}")
    duration = time.monotonic() - t0
    peak = lake_io.log_peak("quality")
    if not args.path:
        write_proof(outcome, started, duration, peak)
        print(f"summary: {SUMMARY_FILE}")
    print(f"duration: {duration:.1f} s")
    if outcome.blocking:
        print(f"RESULT: FAILED - {len(outcome.blocking)} critical expectation(s): "
              + ", ".join(r.name for r in outcome.blocking))
        return 1
    print("RESULT: OK - no critical expectation failed")
    return 0


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see lake_io.exit_process
    # (code 139 during the interpreter shutdown, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
