"""PayFlow data platform: Spark jobs of the lakehouse (step 3).

Layout:
    payflow.common  shared helpers (Spark session, PII masking, Schema Registry, settings)
    payflow.jobs    spark-submit entry points (bronze, silver, gold, verify_no_pan, lake_status)
"""
