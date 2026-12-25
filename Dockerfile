FROM apache/airflow:3.4.0

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
    pyspark==4.0.1 \
    dbt-duckdb==1.12.0
