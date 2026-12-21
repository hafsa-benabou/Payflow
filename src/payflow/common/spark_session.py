"""Spark session of the PayFlow jobs, and the PAN_HASH_SALT check.

The session settings live in /opt/spark/conf/spark-defaults.conf (built into the
image: docker/spark/spark-defaults.conf). The S3A credentials are never in any
configuration: the image entrypoint maps the MinIO variables of .env onto the
standard AWS_* variables, read by EnvironmentVariableCredentialsProvider.
"""

from __future__ import annotations

import os
import sys
from typing import TYPE_CHECKING, Mapping

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SALT_ENV = "PAN_HASH_SALT"
MIN_SALT_LENGTH = 32


def fail(message: str, exit_code: int = 2) -> None:
    """Print an ASCII error message and stop the job (no stack trace)."""
    print(f"ERROR: {message}", file=sys.stderr, flush=True)
    raise SystemExit(exit_code)


def require_salt() -> str:
    """Return the salt of the PAN token, or stop with a clear message.

    The value itself is never printed, only its length when it is too short.
    """
    salt = os.environ.get(SALT_ENV)
    if not salt:
        fail(f"{SALT_ENV} is missing. Add it to .env (at least {MIN_SALT_LENGTH} characters), "
             "e.g. the output of: py -3.11 -c \"import secrets; print(secrets.token_hex(32))\"")
    if len(salt) < MIN_SALT_LENGTH:
        fail(f"{SALT_ENV} is too short ({len(salt)} characters, at least {MIN_SALT_LENGTH} required). "
             "Replace it in .env with a long random value (the value is not shown here).")
    return salt


def create_spark(app_name: str, *, check_salt: bool = True,
                 conf: Mapping[str, str] | None = None) -> tuple[SparkSession, str | None]:
    """Create (or reuse) the Spark session; check the salt first, before any work.

    conf: settings of THIS job only, on top of spark-defaults.conf (e.g. the fraud
    stream's shuffle partitions); None (default) = spark-defaults.conf alone.
    """
    salt = require_salt() if check_salt else None
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark, salt


def log(message: str) -> None:
    """Job progress on stdout, ASCII only (Windows console)."""
    print(message.encode("ascii", "replace").decode("ascii"), flush=True)
