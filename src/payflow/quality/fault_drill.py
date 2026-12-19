"""`.\\pf.ps1 quality-fault`: provoked failure of the silver_transactions suite.

    1. read a sample of silver/transactions (first SAMPLE_ROWS rows of a complete
       scan, every column)
    2. alter it: row 0 gets a negative amount, row 1 a clear card number in `city`
    3. write it as a LOCAL Delta table in /tmp of the container (never MinIO: the
       lake is not touched; the container is --rm, the copy disappears with it)
    4. run the silver_transactions suite on it (same code as `quality --path`)

Expected: exactly the two critical expectations EXPECTED_FAILURES fail, and the
exit code is 1 (the code `.\\pf.ps1 quality` returns on a critical failure, the
one that stops the pipeline before gold).
    exit 1   the suite caught both faults and nothing else (drill passed)
    exit 2   anything else: a fault missed, or other expectations failing
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from payflow.common import settings
from payflow.quality import lake_io, run

DRILL_PATH = "/tmp/payflow-fault-drill/silver_transactions"
SAMPLE_ROWS = 500
# Public Visa test number (Luhn-valid), the same control value as verify_no_pan.
CONTROL_PAN = "4111111111111111"
NEGATIVE_AMOUNT = Decimal("-12.50")
EXPECTED_FAILURES = {"silver.amount_range", "silver.no_clear_pan[city]"}


def build_altered_copy() -> int:
    """Write the altered sample to DRILL_PATH; return its number of rows."""
    import pyarrow as pa
    from deltalake import write_deltalake

    # Every column (the copy must be a complete Silver table), complete scan then the
    # first SAMPLE_ROWS rows: see lake_io.read_first_rows for why not head().
    sample = lake_io.read_first_rows(settings.SILVER_TRANSACTIONS, SAMPLE_ROWS)
    frame = sample.to_pandas()
    frame.loc[0, "amount"] = NEGATIVE_AMOUNT   # fault 1: amount <= 0 (Silver rule AMOUNT_NOT_POSITIVE)
    frame.loc[1, "city"] = CONTROL_PAN         # fault 2: a clear PAN in a text column
    altered = pa.Table.from_pandas(frame, schema=sample.schema, preserve_index=False)
    write_deltalake(DRILL_PATH, altered, mode="overwrite")
    return altered.num_rows


def main() -> int:
    started = datetime.now(timezone.utc)
    print("PayFlow - etape 4 - panne provoquee sur une copie locale d'un echantillon Silver")
    rows = build_altered_copy()
    print(f"altered copy: {rows} rows written to {DRILL_PATH} (local Delta, not MinIO)")
    print("  row 0: amount = -12.50 | row 1: city = <control card number, redacted in the reports>")
    outcome = run.validate(("silver_transactions",), DRILL_PATH)
    run.print_summary(outcome)
    print(f"full results (sanitized): {run.write_reports(outcome, started, DRILL_PATH)}")
    lake_io.log_peak("quality-fault")

    failed = {r.name for r in outcome.blocking}
    print(f"expected critical failures: {sorted(EXPECTED_FAILURES)}")
    print(f"observed critical failures: {sorted(failed)}")
    if failed == EXPECTED_FAILURES:
        print("RESULT: DRILL OK - both faults caught, nothing else failed: exit code 1 as expected")
        return 1
    missed = sorted(EXPECTED_FAILURES - failed)
    extra = sorted(failed - EXPECTED_FAILURES)
    print(f"RESULT: DRILL FAILED - missed {missed}, unexpected {extra}: exit code 2")
    return 2


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see lake_io.exit_process
    # (code 139 during the interpreter shutdown, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
