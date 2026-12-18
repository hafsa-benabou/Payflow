"""One-off repair of the Bronze rows written before the PERMISSIVE fix of avro_decode.

Before the fix, from_avro (PERMISSIVE mode) turned an undecodable Avro body into a
struct whose fields are ALL null, not into a null struct: those rows were written
with decode_status = 'OK', decode_error null and every business field null.
transaction_id is a required Avro string, so a really decoded row always has one:
"OK without transaction_id" can only be such a decode failure.

One Delta UPDATE marks them as what they are:

    UPDATE delta.`s3a://bronze/transactions`
       SET decode_status = 'DECODE_ERROR', decode_error = 'AVRO_DECODE_FAILED'
     WHERE decode_status = 'OK' AND transaction_id IS NULL

The UPDATE is a new table version: the previous one stays readable by time travel
(versionAsOf), which this job checks after the write. Only the files holding the
matching rows are rewritten; the other rows and every other column are unchanged.

Safe to re-run: once repaired no row matches and nothing is committed.
--expect N: refuse to write when the number of matching rows is not N (0 is always
accepted: already repaired). Logs counts only, never a row value.
"""

from __future__ import annotations

import argparse

from payflow.common import settings
from payflow.common.spark_session import create_spark, fail, log

PREDICATE = "decode_status = 'OK' AND transaction_id IS NULL"
NEW_VALUES = {"decode_status": "'DECODE_ERROR'", "decode_error": "'AVRO_DECODE_FAILED'"}
# Columns set by the Bronze job itself (not decoded from the message).
TECHNICAL_COLUMNS = frozenset({
    "schema_id", "decode_status", "decode_error", "raw_value_sha256", "kafka_topic", "kafka_partition",
    "kafka_offset", "kafka_timestamp", "kafka_key", "ingestion_timestamp", "ingestion_date",
})


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mark the PERMISSIVE decode failures of Bronze as DECODE_ERROR.")
    parser.add_argument("--expect", type=int, default=None,
                        help="number of rows that must match, otherwise nothing is written (0 is always accepted)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    spark, _ = create_spark("payflow-bronze-repair", check_salt=False)
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    path = settings.BRONZE_TRANSACTIONS
    if not DeltaTable.isDeltaTable(spark, path):
        fail(f"no Delta table at {path}: run the Bronze job first")
    table = DeltaTable.forPath(spark, path)
    version_before = table.history(1).select("version").collect()[0][0]
    frame = table.toDF()
    business = [c for c in frame.columns if c not in TECHNICAL_COLUMNS]
    all_business_null = F.coalesce(*[F.col(c).cast("string") for c in business]).isNull()

    def status_counts(df) -> dict[str, int]:
        return {r["decode_status"]: r["count"] for r in df.groupBy("decode_status").count().collect()}

    total_before = frame.count()
    status_before = status_counts(frame)
    c = frame.where(PREDICATE).agg(
        F.count(F.lit(1)).alias("matching"),
        F.sum(all_business_null.cast("int")).alias("all_null"),
    ).collect()[0]
    matching, all_null = c["matching"], c["all_null"] or 0
    by_schema = sorted((str(r["schema_id"]), r["count"])
                       for r in frame.where(PREDICATE).groupBy("schema_id").count().collect())

    log(f"bronze repair: table {path}, Delta version {version_before}, {total_before} rows, "
        f"by decode_status {dict(sorted(status_before.items()))}")
    log(f"bronze repair: predicate  {PREDICATE}")
    log(f"bronze repair: matching rows {matching} (every business field null: {all_null}; "
        f"by schema_id: {', '.join(f'{k}={v}' for k, v in by_schema) or '-'})")

    if matching == 0:
        log("bronze repair: nothing to repair (already done), no new version")
        spark.stop()
        return
    if args.expect is not None and matching != args.expect:
        fail(f"{matching} matching rows, {args.expect} expected: nothing written")

    table.update(condition=PREDICATE, set=NEW_VALUES)

    last = table.history(1).select("version", "operation", "operationMetrics").collect()[0]
    metrics = last["operationMetrics"] or {}
    updated = int(metrics.get("numUpdatedRows", -1))
    after = spark.read.format("delta").load(path)
    total_after = after.count()
    status_after = status_counts(after)
    left = after.where(PREDICATE).count()
    repaired = after.where("decode_error = 'AVRO_DECODE_FAILED'").count()
    old_version_matching = (spark.read.format("delta").option("versionAsOf", version_before).load(path)
                            .where(PREDICATE).count())

    log("-------------------- bronze repair summary --------------------")
    log(f"operation         : {last['operation']} -> Delta version {last['version']} (was {version_before})")
    log(f"rows updated      : {updated} (numUpdatedRows); files added {metrics.get('numAddedFiles', '?')}, "
        f"removed {metrics.get('numRemovedFiles', '?')}")
    log(f"rows in the table : {total_after} (before {total_before})")
    log(f"by decode_status  : {dict(sorted(status_after.items()))} (before {dict(sorted(status_before.items()))})")
    log(f"still matching    : {left} (expected 0); rows with AVRO_DECODE_FAILED: {repaired}")
    log(f"time travel       : version {version_before} still has {old_version_matching} matching rows "
        f"(readable with versionAsOf={version_before})")
    problems = []
    if last["operation"] != "UPDATE" or last["version"] != version_before + 1:
        problems.append("the last commit is not this UPDATE")
    if updated != matching:
        problems.append(f"{updated} rows updated, {matching} expected")
    if total_after != total_before or left != 0 or old_version_matching != matching:
        problems.append("row counts after the UPDATE are not the expected ones")
    spark.stop()
    if problems:
        fail("; ".join(problems))


if __name__ == "__main__":
    main()
