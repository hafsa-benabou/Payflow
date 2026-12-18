"""Small helpers on the Delta lake: existence, version, content fingerprint."""

from __future__ import annotations


def is_delta_table(spark, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def latest_version(spark, path: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").collect()[0]["version"])


def fingerprint(frame) -> str:
    """Order-independent hash of the whole content ("rows:hash"): two runs that
    produce the same rows give the same fingerprint, whatever the file layout."""
    from pyspark.sql import functions as F

    row = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")).alias("hash_sum"),
    ).collect()[0]
    return f"{row['rows']}:{row['hash_sum'] or 0}"


def glob_exists(spark, pattern: str) -> bool:
    """True if at least one file matches a Hadoop glob (s3a://bucket/path/*.json)."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(pattern)
    statuses = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).globStatus(path)
    return statuses is not None and len(statuses) > 0
