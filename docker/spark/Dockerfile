# syntax=docker/dockerfile:1
# =============================================================================
# PayFlow - Spark image (step 3): Spark 3.5 + Kafka + Avro + Delta Lake + S3A
# Step 5 (tag ...-py1): + pandas, pyarrow, numpy for applyInPandasWithState, and the
# /checkpoints mount point of the fraud stream (owned by spark).
# -----------------------------------------------------------------------------
# Everything is resolved at BUILD time (JARs in /opt/spark/jars, Python packages):
# "docker compose run spark ..." never downloads anything.
# Base: latest 3.5 patch published on Docker Hub (checked 2026-12-18),
# digest sha256:f1110dcf657da69b714af4c5aa91655f966570f0bd4c3c78e5ea31163b47bb3c
# (Java 17, Python 3.10, Ubuntu 22.04, Hadoop client 3.3.4).
# =============================================================================
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# --- Extra JARs, pinned and verified -------------------------------------------
# Versions aligned on Spark 3.5.10 (its pom: kafka-clients 3.4.1, commons-pool2
# 2.11.1, Hadoop 3.3.4); Delta 3.3.3 is built for Spark 3.5. The base image already
# ships xz 1.9 (needed by spark-avro), jsr305 and antlr4-runtime 4.9.3 (needed by
# Delta): they are NOT added twice. Each file is checked against its SHA-256
# (computed from Maven Central after checking the published .sha1).
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eu; \
    cd /opt/spark/jars; \
    fetch() { \
      file="$(basename "$1")"; \
      curl -fsSL --retry 3 -o "$file" "${MAVEN}/$1"; \
      echo "$2  $file" | sha256sum -c --quiet -; \
      echo "added $file"; \
    }; \
    fetch org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar 090dfdc381fd65861e79a49fd7fa5ab4c6aea08487adf440433b697368604a32; \
    fetch org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar a95a4be3347284932ca19a9fceaef7e8b86773871899ad0cd2c91de28feb8c7e; \
    fetch org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar 9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6; \
    fetch org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83; \
    fetch org/apache/spark/spark-avro_2.12/3.5.10/spark-avro_2.12-3.5.10.jar 1ca42bf7a79715db0509b34f61ea903d8bb094488905737bad486c0a2587f88d; \
    fetch io/delta/delta-spark_2.12/3.3.3/delta-spark_2.12-3.3.3.jar 4912bf902a1c453aba3bd838ff212dedd357155212f9bb37a6b47d97f2827ebc; \
    fetch io/delta/delta-storage/3.3.3/delta-storage-3.3.3.jar 45ad193053fd30cebe6d9ab1889873cde39b223a0f210e00ebee8b6642476901; \
    fetch org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar 53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a; \
    fetch com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar 873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5

# --- Python packages -----------------------------------------------------------
# delta-spark with --no-deps: only the Python API (DeltaTable, MERGE); the image
# already has PySpark 3.5.10 in /opt/spark/python, a second pyspark must not be
# installed. The other packages (requirements-spark.txt: pytest, PyYAML and, for
# step 5, pandas/pyarrow/numpy used by applyInPandasWithState) are installed with
# every transitive version frozen (-c constraints-spark.txt, generated in this
# image by .\pf.ps1 spark-constraints) and wheels only: a rebuild gives the same set.
# pip check: the only accepted findings are the two dependencies of delta-spark
# left out on purpose by --no-deps (pyspark comes from /opt/spark/python, and
# importlib-metadata is only used by delta's pip helper, never by the jobs).
# The .pth file puts that PySpark and the mounted project code (/opt/payflow/src)
# on the path of every python3 process (spark-submit, pytest).
COPY requirements-spark.txt constraints-spark.txt /tmp/requirements/
RUN set -eu; \
    pip_install="python3 -m pip install --no-cache-dir --disable-pip-version-check -c /tmp/requirements/constraints-spark.txt"; \
    $pip_install --no-deps delta-spark==3.3.3; \
    $pip_install --only-binary=:all: -r /tmp/requirements/requirements-spark.txt; \
    python3 -m pip check --disable-pip-version-check > /tmp/pip-check.txt || true; \
    if grep -v -x -e 'delta-spark 3.3.3 requires importlib-metadata, which is not installed.' \
                  -e 'delta-spark 3.3.3 requires pyspark, which is not installed.' /tmp/pip-check.txt | grep -q .; then \
      cat /tmp/pip-check.txt; exit 1; \
    fi; \
    site_dir="$(python3 -c 'import site; print(site.getsitepackages()[0])')"; \
    py4j_zip="$(ls /opt/spark/python/lib/py4j-*-src.zip)"; \
    printf '%s\n' /opt/spark/python "$py4j_zip" /opt/payflow/src > "$site_dir/payflow.pth"; \
    python3 -c "import pyspark, delta.tables, yaml, pytest, pandas, pyarrow, numpy; \
print('pyspark', pyspark.__version__, '| pandas', pandas.__version__, '| pyarrow', pyarrow.__version__, \
'| numpy', numpy.__version__)"; \
    rm -rf /tmp/requirements /tmp/pip-check.txt

# --- Configuration -------------------------------------------------------------
COPY spark-defaults.conf log4j2.properties /opt/spark/conf/
COPY --chmod=0755 entrypoint.sh /opt/payflow/bin/entrypoint.sh
# /checkpoints: mount point of the named volume fraud_checkpoints (step 5). Docker
# gives a new, empty volume the owner of the image directory: "spark" can write.
RUN mkdir -p /opt/payflow/src /opt/payflow/config /opt/payflow/tests /opt/payflow/docs/preuves \
             /opt/payflow/schemas /checkpoints \
    && chown -R spark:spark /opt/payflow /checkpoints

# Tests are mounted read-only: no .pyc files, no pytest cache.
# The base image does not put $SPARK_HOME/bin on the PATH: "spark-submit" would not
# be found by the pass-through entrypoint.
ENV PATH=/opt/spark/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER spark
WORKDIR /opt/payflow
ENTRYPOINT ["/opt/payflow/bin/entrypoint.sh"]
CMD ["spark-submit", "--version"]
