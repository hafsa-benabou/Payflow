"""State of the 6 Delta tables: rows, Delta version, content fingerprint and the
3 latest operations of DESCRIBE HISTORY. Read-only."""

from __future__ import annotations

from payflow.common import settings
from payflow.common.lake import fingerprint, is_delta_table
from payflow.common.spark_session import create_spark, log

# Most telling metric of each Delta operation.
METRICS = ("numOutputRows", "numTargetRowsInserted", "numUpdatedRows", "numFiles", "numAddedFiles", "numRemovedFiles")


def main() -> None:
    spark, _ = create_spark("payflow-lake-status", check_salt=False)
    from pyspark.sql import functions as F

    log(f"{'table':<30} {'rows':>7} {'version':>7}  fingerprint (rows:hash)")
    histories = {}
    for name, path in settings.TABLES.items():
        if not is_delta_table(spark, path):
            log(f"{name:<30} {'-':>7} {'-':>7}  (missing: {path})")
            continue
        frame = spark.read.format("delta").load(path)
        history = (spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
                   .select("version", "timestamp", "operation", "operationMetrics")
                   .orderBy(F.desc("version")).limit(3).collect())
        histories[name] = history
        log(f"{name:<30} {frame.count():>7} {history[0]['version']:>7}  {fingerprint(frame)}")
    log("")
    log("3 latest operations per table (DESCRIBE HISTORY)")
    for name, history in histories.items():
        log(f"  {name}")
        for h in history:
            metrics = h["operationMetrics"] or {}
            shown = ", ".join(f"{k}={metrics[k]}" for k in METRICS if k in metrics)
            log(f"    v{h['version']:<4} {h['timestamp']:%Y-%m-%d %H:%M:%S}Z  {h['operation']:<18} {shown}")
    spark.stop()


if __name__ == "__main__":
    main()
