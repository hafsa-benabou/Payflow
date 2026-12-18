"""Bronze ingestion: Kafka topic 'transactions' -> Delta table s3a://bronze/transactions.

Structured Streaming with trigger(availableNow=True): reads everything not yet
ingested (checkpoint), in micro-batches of at most MAX_OFFSETS_PER_TRIGGER offsets,
then stops. Re-running it ingests only the new messages.

Each micro-batch (foreachBatch):
  1. decode every message with its writer schema, projected on the latest schema;
  2. compute pan_masked and pan_token from the PAN, then DROP the PAN: no column
     card_pan / value / payload is ever written (checked before the write);
  3. append to Delta with txnAppId/txnVersion = batch id: if a batch is replayed
     after a crash, Delta skips it (exactly-once write).

Logs: counts per batch, per schema_id and per decode_status. Never a PAN or the salt.
"""

from __future__ import annotations

from collections import Counter

from payflow.common import settings
from payflow.common.avro_decode import decode_kafka_values
from payflow.common.pii import mask_pan_col, pan_token_col
from payflow.common.schema_registry import SchemaRegistry
from payflow.common.spark_session import create_spark, fail, log

APP_ID = "payflow-bronze"


def build_bronze_frame(batch_df, registry: SchemaRegistry, reader_schema: str, salt: str):
    """Kafka rows -> Bronze rows (no PAN). Returns (DataFrame, DecodeInfo)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    decoded, info = decode_kafka_values(batch_df, registry, reader_schema)
    data_type = decoded.schema["data"].dataType
    business_fields = [name for name in data_type.fieldNames() if name != settings.PAN_FIELD]
    pan = F.col(f"data.{settings.PAN_FIELD}")
    ok = F.col("decode_error").isNull()  # same verdict as decode_error, by construction

    bronze = decoded.select(
        *[F.col(f"data.{name}").alias(name) for name in business_fields],
        mask_pan_col(pan).alias("pan_masked"),
        pan_token_col(pan, salt).alias("pan_token"),
        F.col("schema_id"),
        F.when(ok, F.lit("OK")).otherwise(F.lit("DECODE_ERROR")).alias("decode_status"),
        F.col("decode_error"),
        F.sha2(F.col("value"), 256).alias("raw_value_sha256"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.current_timestamp().alias("ingestion_timestamp"),
    ).withColumn("ingestion_date", F.to_date("ingestion_timestamp"))

    # Guard: never write the PAN or the raw message, whatever the schema becomes.
    leaked = sorted(settings.FORBIDDEN_COLUMNS & {c.lower() for c in bronze.columns})
    nested = [f.name for f in bronze.schema.fields if isinstance(f.dataType, StructType)]
    if leaked or nested:
        raise RuntimeError(f"refusing to write Bronze: forbidden columns {leaked}, nested columns {nested}")
    return bronze, info


def main() -> None:
    spark, salt = create_spark("payflow-bronze-ingest")
    from pyspark import StorageLevel
    from pyspark.errors import StreamingQueryException

    registry = SchemaRegistry(settings.SCHEMA_REGISTRY_URL)
    latest = registry.latest(settings.VALUE_SUBJECT)
    log(f"bronze: topic={settings.TOPIC} reader schema={settings.VALUE_SUBJECT} v{latest.version} (id {latest.schema_id}) "
        f"maxOffsetsPerTrigger={settings.MAX_OFFSETS_PER_TRIGGER}")
    log(f"bronze: target={settings.BRONZE_TRANSACTIONS} checkpoint={settings.BRONZE_CHECKPOINT}")

    totals: Counter = Counter()

    def process(batch_df, batch_id: int) -> None:
        bronze, info = build_bronze_frame(batch_df, registry, latest.schema, salt)
        # Cache the SANITIZED rows only (no PAN, no raw value): one Kafka read for the
        # counts and the write, and a single ingestion_timestamp for the whole batch.
        bronze = bronze.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            stats = bronze.groupBy("schema_id", "decode_status").count().collect()
            rows = sum(r["count"] for r in stats)
            if rows == 0:
                log(f"batch {batch_id}: empty, nothing written")
                return
            by_schema = Counter()
            by_status = Counter()
            for r in stats:
                by_schema[str(r["schema_id"])] += r["count"]
                by_status[r["decode_status"]] += r["count"]
            errors = {r["decode_error"]: r["count"] for r in bronze.where("decode_error IS NOT NULL")
                      .groupBy("decode_error").count().collect()}
            (bronze.write.format("delta").mode("append")
             .option("txnAppId", APP_ID).option("txnVersion", batch_id)
             .option("mergeSchema", "true")  # a new optional field of the schema becomes a new column
             .partitionBy("ingestion_date")
             .save(settings.BRONZE_TRANSACTIONS))
            totals["rows"] += rows
            totals["batches"] += 1
            for key, count in by_status.items():
                totals[key] += count
            for key, count in errors.items():
                totals[f"error:{key}"] += count
            schemas = ", ".join(f"{k}={v}" for k, v in sorted(by_schema.items()))
            statuses = ", ".join(f"{k}={v}" for k, v in sorted(by_status.items()))
            detail = f" | errors {dict(sorted(errors.items()))}" if errors else ""
            unknown = f" | unknown schema ids {info.unknown_ids}" if info.unknown_ids else ""
            log(f"batch {batch_id}: {rows} rows | by schema_id: {schemas} | by decode_status: {statuses}{detail}{unknown}")
        finally:
            bronze.unpersist()

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("subscribe", settings.TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", settings.MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    query = (
        source.writeStream.queryName("bronze_transactions")
        .foreachBatch(process)
        .option("checkpointLocation", settings.BRONZE_CHECKPOINT)
        .trigger(availableNow=True)
        .start()
    )
    try:
        query.awaitTermination()
    except StreamingQueryException as exc:
        # The message of a streaming failure never contains row values.
        fail(f"bronze ingestion failed: {str(exc).splitlines()[0]}", exit_code=1)

    table = spark.read.format("delta").load(settings.BRONZE_TRANSACTIONS)
    total_rows = table.count()
    version = spark.sql(f"DESCRIBE HISTORY delta.`{settings.BRONZE_TRANSACTIONS}` LIMIT 1").collect()[0]["version"]
    by_status = {r["decode_status"]: r["count"] for r in table.groupBy("decode_status").count().collect()}
    log("-------------------- bronze summary --------------------")
    log(f"this run          : {totals['rows']} rows in {totals['batches']} batch(es) "
        f"(OK={totals['OK']}, DECODE_ERROR={totals['DECODE_ERROR']})")
    errors = {k.split(':', 1)[1]: v for k, v in totals.items() if k.startswith("error:")}
    if errors:
        log(f"decode errors     : {dict(sorted(errors.items()))}")
    log(f"bronze table      : {total_rows} rows, Delta version {version}, by decode_status {dict(sorted(by_status.items()))}")
    spark.stop()


if __name__ == "__main__":
    main()
