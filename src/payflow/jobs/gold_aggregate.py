"""Gold: Silver -> 3 aggregated Delta tables, fully recomputed (mode overwrite).

    s3a://gold/daily_kpis      event_date, channel, currency
    s3a://gold/merchant_daily  event_date, merchant_id, currency
    s3a://gold/country_daily   event_date, country, currency

currency is ALWAYS part of the key: amounts of different currencies are never
added together. Amounts stay decimal (never float), so a re-run produces exactly
the same values (checked with an order-independent content fingerprint).
"""

from __future__ import annotations

from payflow.common import settings
from payflow.common.lake import fingerprint, latest_version
from payflow.common.spark_session import create_spark, log

MONEY = "decimal(18,2)"


def build_tables(silver):
    from pyspark.sql import functions as F

    approved = F.col("status") == "APPROVED"
    approved_amount = F.coalesce(F.sum(F.when(approved, F.col("amount"))), F.lit(0)).cast(MONEY)
    fraud_count = F.sum(F.col("is_fraud_injected").cast("int")).cast("long")

    daily_kpis = silver.groupBy("event_date", "channel", "currency").agg(
        F.count(F.lit(1)).alias("tx_count"),
        F.sum(approved.cast("int")).cast("long").alias("approved_count"),
        F.sum((F.col("status") == "DECLINED").cast("int")).cast("long").alias("declined_count"),
        approved_amount.alias("approved_amount"),
        F.avg(F.when(approved, F.col("amount"))).cast(MONEY).alias("avg_approved_amount"),
        fraud_count.alias("fraud_injected_count"),
    )
    merchant_daily = silver.groupBy("event_date", "merchant_id", "currency").agg(
        F.count(F.lit(1)).alias("tx_count"),
        approved_amount.alias("approved_amount"),
        F.countDistinct("customer_id").alias("distinct_customers"),
    )
    country_daily = silver.groupBy("event_date", "country", "currency").agg(
        F.count(F.lit(1)).alias("tx_count"),
        approved_amount.alias("approved_amount"),
        fraud_count.alias("fraud_injected_count"),
    )
    return {
        "gold.daily_kpis": (daily_kpis, settings.GOLD_DAILY_KPIS),
        "gold.merchant_daily": (merchant_daily, settings.GOLD_MERCHANT_DAILY),
        "gold.country_daily": (country_daily, settings.GOLD_COUNTRY_DAILY),
    }


def main() -> None:
    spark, _ = create_spark("payflow-gold-aggregate")
    from pyspark import StorageLevel

    silver = spark.read.format("delta").load(settings.SILVER_TRANSACTIONS).persist(StorageLevel.MEMORY_AND_DISK)
    log(f"gold: source silver.transactions = {silver.count()} rows")
    for name, (frame, path) in build_tables(silver).items():
        (frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .partitionBy("event_date").save(path))
        written = spark.read.format("delta").load(path)
        log(f"{name:<20} {written.count():>6} rows | Delta version {latest_version(spark, path)} | "
            f"fingerprint {fingerprint(written)}")
    silver.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
