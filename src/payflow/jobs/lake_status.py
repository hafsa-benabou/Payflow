"""State of the Delta tables: rows, Delta version, content fingerprint, the 3 latest
operations of DESCRIBE HISTORY and the protocol of DESCRIBE DETAIL. Read-only.

The protocol tells which readers can open a table: minReaderVersion 1 with no
reader feature (no deletion vectors, no column mapping) can be read by any Delta
reader, delta-rs included (step 4, quality container)."""

from __future__ import annotations

from payflow.common import settings
from payflow.common.lake import fingerprint, is_delta_table
from payflow.common.spark_session import create_spark, log

# Most telling metric of each Delta operation.
METRICS = ("numOutputRows", "numTargetRowsInserted", "numUpdatedRows", "numFiles", "numAddedFiles", "numRemovedFiles")


def main() -> None:
    spark, _ = create_spark("payflow-lake-status", check_salt=False)
    from pyspark.sql import functions as F

    log(f"{'table':<34} {'rows':>7} {'version':>7}  fingerprint (rows:hash)")
    histories = {}
    details = {}
    for name, path in settings.TABLES.items():
        if not is_delta_table(spark, path):
            log(f"{name:<34} {'-':>7} {'-':>7}  (missing: {path})")
            continue
        frame = spark.read.format("delta").load(path)
        history = (spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
                   .select("version", "timestamp", "operation", "operationMetrics")
                   .orderBy(F.desc("version")).limit(3).collect())
        histories[name] = history
        details[name] = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0].asDict()
        log(f"{name:<34} {frame.count():>7} {history[0]['version']:>7}  {fingerprint(frame)}")
    log("")
    log("3 latest operations per table (DESCRIBE HISTORY)")
    for name, history in histories.items():
        log(f"  {name}")
        for h in history:
            metrics = h["operationMetrics"] or {}
            shown = ", ".join(f"{k}={metrics[k]}" for k in METRICS if k in metrics)
            log(f"    v{h['version']:<4} {h['timestamp']:%Y-%m-%d %H:%M:%S}Z  {h['operation']:<18} {shown}")
    log("")
    log("Protocol (DESCRIBE DETAIL): reader/writer versions, table features, deletion vectors")
    log(f"  {'table':<34} {'reader':>6} {'writer':>6}  table features / delta.enableDeletionVectors")
    for name, detail in details.items():
        features = detail.get("tableFeatures") or []
        properties = detail.get("properties") or {}
        deletion_vectors = properties.get("delta.enableDeletionVectors", "not set (false)")
        log(f"  {name:<34} {detail.get('minReaderVersion'):>6} {detail.get('minWriterVersion'):>6}  "
            f"{', '.join(features) if features else '-'} / {deletion_vectors}")
    spark.stop()


if __name__ == "__main__":
    main()
