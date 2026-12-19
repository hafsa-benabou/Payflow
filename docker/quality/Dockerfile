# syntax=docker/dockerfile:1
# =============================================================================
# PayFlow - quality image (step 4): Great Expectations + delta-rs, no JVM
# -----------------------------------------------------------------------------
# Option A of docs/etape-4-qualite.md: the quality jobs only READ a few columns
# of 65 000-row tables, so they run in a light Python container (target < 600 MB)
# instead of a Spark driver (> 1 GB, step 3 measures).
# Base: python:3.11-slim (Debian trixie), Python 3.11.18, pinned by digest
# (checked 2026-12-18: the same digest as the python:3.11-slim tag that day).
# Everything is installed at BUILD time: "docker compose run quality ..."
# downloads nothing.
# =============================================================================
FROM python:3.11.18-slim-trixie@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

# No pip cache in the image, no "new pip version" notice, no .pyc next to the
# read-only mounted code, unbuffered output (lines appear as the job runs).
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# --only-binary=:all: wheels only (no compiler in a slim image, and the versions
# are the ones resolved from wheels). -c: every transitive version frozen.
# pip check: the installed set is consistent. The import line fails the build if
# a wheel is broken (step 3 lesson: a truncated library is only seen at run time).
COPY requirements-quality.txt constraints-quality.txt /tmp/requirements/
RUN set -eu; \
    python -m pip install --only-binary=:all: \
        -r /tmp/requirements/requirements-quality.txt -c /tmp/requirements/constraints-quality.txt; \
    python -m pip check; \
    python -c "import great_expectations as gx, deltalake, pyarrow, pandas, yaml, pytest; \
print('great_expectations', gx.__version__, '| deltalake', deltalake.__version__, '| pyarrow', pyarrow.__version__, \
'| pandas', pandas.__version__)"; \
    rm -rf /tmp/requirements

# Non-root user (fixed uid/gid 10001, no login shell, no home directory).
RUN groupadd --gid 10001 payflow \
    && useradd --uid 10001 --gid payflow --no-create-home --home-dir /tmp --shell /usr/sbin/nologin payflow \
    && mkdir -p /opt/payflow/src /opt/payflow/config /opt/payflow/tests /opt/payflow/docs/preuves \
        /opt/payflow/reports/quality \
    && chown -R payflow:payflow /opt/payflow

# PYTHONPATH: the project code is mounted read-only in /opt/payflow/src.
# GX_ANALYTICS_ENABLED=false: GX sends no usage statistics.
# HOME=/tmp: the only writable place for a library cache (the container is --rm).
ENV PYTHONPATH=/opt/payflow/src \
    GX_ANALYTICS_ENABLED=false \
    HOME=/tmp

USER payflow
WORKDIR /opt/payflow
CMD ["python", "-m", "payflow.quality.run"]
