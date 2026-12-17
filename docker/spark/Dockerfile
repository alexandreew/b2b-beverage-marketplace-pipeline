# PySpark 4.1 with Delta 4.1 (same versions as Databricks Runtime 18 LTS).
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONPATH=/workspace/src

WORKDIR /workspace
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project --group spark

# Download the Delta JARs at build time, so the container needs no network at runtime.
RUN python -c "from delta import configure_spark_with_delta_pip as c; \
from pyspark.sql import SparkSession as S; \
c(S.builder.master('local[1]')).getOrCreate().stop()"
