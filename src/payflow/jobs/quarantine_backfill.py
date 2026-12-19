"""Quarantine backfill: recompute the quarantine from ALL of Bronze.

    .\\pf.ps1 quarantine-backfill

Same classification as silver_transform (payflow.common.classification, one shared
code), but only the two quarantine tables are written (insert-only MERGE on the
Bronze key: a second run adds 0 row). silver/transactions is only READ: its row
count, Delta version and content fingerprint are compared before and after, and
the job fails (exit 1) if anything changed.

decode_status and decode_error are re-read from Bronze (version 7 since the step 3
repair), so the 9 PERMISSIVE decode failures are quarantined as DECODE_ERROR with a
consistent decode_status, unlike their copies in the step 3 table
silver/transactions_rejected (kept as it is, never written again).

Consistency check: the VALID rows computed here must be exactly the rows of
silver/transactions (otherwise a row would be in Silver AND in quarantine, or in
neither): exit 1 with the counts if they differ.
"""

from __future__ import annotations

import sys

from payflow.common import settings
from payflow.common.classification import (
    check_rejection_codes, classify, merge_insert_only, new_run, read_bronze_snapshot,
)
from payflow.common.lake import fingerprint, latest_version
from payflow.common.settings import load_silver_rules
from payflow.common.spark_session import create_spark, fail, log


def silver_state(spark) -> tuple[int, int, str]:
    """(rows, Delta version, fingerprint) of silver/transactions."""
    frame = spark.read.format("delta").load(settings.SILVER_TRANSACTIONS)
    return frame.count(), latest_version(spark, settings.SILVER_TRANSACTIONS), fingerprint(frame)


def main() -> None:
    # No PAN is read or computed here (pan_masked/pan_token come from Bronze): no salt.
    spark, _ = create_spark("payflow-quarantine-backfill", check_salt=False)
    from delta.tables import DeltaTable

    rules = load_silver_rules()
    check_rejection_codes(rules)
    if not DeltaTable.isDeltaTable(spark, settings.SILVER_TRANSACTIONS):
        fail("silver/transactions is missing: run .\\pf.ps1 silver first")
    bronze_version, bronze = read_bronze_snapshot(spark, settings.BRONZE_TRANSACTIONS)
    run = new_run("backfill", bronze_version)
    log(f"backfill: bronze version {bronze_version}, run_id {run.run_id}")

    before = silver_state(spark)
    result = classify(bronze, rules, run)
    inserted_rejected = merge_insert_only(spark, result.rejected, settings.QUARANTINE_REJECTED, "bronze_record_id")
    inserted_duplicates = merge_insert_only(spark, result.duplicates, settings.QUARANTINE_DUPLICATES, "bronze_record_id")
    after = silver_state(spark)

    silver_ids = spark.read.format("delta").load(settings.SILVER_TRANSACTIONS).select("bronze_record_id")
    valid_ids = result.valid.select("bronze_record_id")
    valid_not_in_silver = valid_ids.subtract(silver_ids).count()
    silver_not_valid = silver_ids.subtract(valid_ids).count()
    counts = {
        "bronze": result.typed.count(),
        "valid": result.valid.count(),
        "rejected": result.rejected.count(),
        "duplicates": result.duplicates.count(),
    }
    quarantine_rows = spark.read.format("delta").load(settings.QUARANTINE_REJECTED).count()
    duplicate_rows = spark.read.format("delta").load(settings.QUARANTINE_DUPLICATES).count()

    log("-------------------- quarantine backfill summary --------------------")
    log(f"classified from bronze v{bronze_version} : {counts['bronze']} rows = valid {counts['valid']} + rejected "
        f"{counts['rejected']} + duplicates {counts['duplicates']} "
        f"({counts['valid'] + counts['rejected'] + counts['duplicates']})")
    log(f"MERGE this run            : quarantine.transactions_rejected +{inserted_rejected}, "
        f"quarantine.transactions_duplicates +{inserted_duplicates}")
    log(f"tables now                : quarantine.transactions_rejected {quarantine_rows}, "
        f"quarantine.transactions_duplicates {duplicate_rows}")
    log(f"silver.transactions before: {before[0]} rows, version {before[1]}, fingerprint {before[2]}")
    log(f"silver.transactions after : {after[0]} rows, version {after[1]}, fingerprint {after[2]}")
    log(f"valid computed vs silver  : {valid_not_in_silver} valid rows missing from silver, "
        f"{silver_not_valid} silver rows not valid any more")
    result.typed.unpersist()
    spark.stop()

    problems = []
    if before != after:
        problems.append("silver/transactions changed during the backfill")
    if valid_not_in_silver or silver_not_valid:
        problems.append("the valid rows differ from silver/transactions (run .\\pf.ps1 silver, then reconcile)")
    if counts["valid"] + counts["rejected"] + counts["duplicates"] != counts["bronze"]:
        problems.append("valid + rejected + duplicates != bronze")
    if problems:
        log("RESULT: FAILED - " + "; ".join(problems))
        sys.exit(1)
    log("RESULT: OK - silver unchanged, quarantine consistent with silver")


if __name__ == "__main__":
    main()
