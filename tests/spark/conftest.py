"""Spark session for the container tests: local[1], no S3, no Kafka.

Delta Lake is available (extensions and JARs come from the image's
spark-defaults.conf, read when the session starts): the tests that need a Delta
table write it in their tmp_path, never in MinIO.
"""

import pytest


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("payflow-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
