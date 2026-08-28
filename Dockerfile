FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    DAGSTER_HOME=/dagster_home \
    RAW_BLOB_ROOT=/app/raw

WORKDIR /app

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest/ ingest/
COPY orchestration/ orchestration/
COPY simulator/ simulator/
# .dockerignore excludes data/*.csv, so this ships the registries only.
COPY data/ data/

RUN mkdir -p /app/raw /app/raw_sim /dagster_home
