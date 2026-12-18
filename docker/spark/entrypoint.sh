#!/bin/bash
# PayFlow Spark entrypoint: gives S3A its credentials, then hands over to the
# entrypoint of the apache/spark image (tini, pass-through of the command).
#
# The credentials are read by com.amazonaws.auth.EnvironmentVariableCredentialsProvider
# (spark-defaults.conf) from the standard AWS_* variables, which are mapped here from
# the MinIO variables (interpolated from .env by the "environment" block of the spark
# service). They are never written in a Spark or Hadoop configuration, never passed on
# a command line, never printed.
set -euo pipefail

export AWS_ACCESS_KEY_ID="${MINIO_ROOT_USER:?MINIO_ROOT_USER missing: set it in .env (spark service environment)}"
export AWS_SECRET_ACCESS_KEY="${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD missing: set it in .env (spark service environment)}"

exec /opt/entrypoint.sh "$@"
