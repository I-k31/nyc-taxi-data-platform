# NYC Taxi Data Engineering Platform

An end-to-end data engineering platform that ingests, processes, validates, and transforms NYC Yellow Taxi trip data into analytical datasets. Built with **Python, PySpark, Apache Airflow, dbt, DuckDB, and Docker**.

The project implements a layered data architecture, automates the ETL workflow through Airflow, and uses dbt to build and test analytical models.

## Project Overview

This project demonstrates an end-to-end data pipeline using the January 2025 NYC Yellow Taxi trip dataset.

Raw Parquet data is ingested into a Bronze layer, cleaned and validated through PySpark transformations into a Silver layer, and aggregated into a Gold layer for analytical use. dbt provides a complementary SQL transformation workflow, building staging and analytical models on top of the cleaned data.

Apache Airflow orchestrates the complete workflow, from ingestion through transformation and testing.

## Architecture

```mermaid
flowchart TD
    A["NYC TLC Yellow Taxi Data<br/>January 2025 Parquet"] --> B["Python Ingestion"]
    B --> C["Bronze Layer<br/>Raw Parquet"]
    C --> D["PySpark Transformation"]
    D --> E["Silver Layer<br/>Cleaned Parquet"]
    E --> F["PySpark Aggregations"]
    F --> G["Gold Layer<br/>Hourly, Daily, Zone Metrics"]

    E --> H["dbt + DuckDB"]
    H --> I["Staging Model"]
    I --> J["Analytical Mart Models"]

    K["Apache Airflow"] -.-> B
    K -.-> D
    K -.-> F
    K -.-> L["Python Data Quality Tests"]
    K -.-> H

    J --> M["dbt Data Tests"]
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and pipeline logic |
| PySpark | Distributed data processing and transformation |
| Apache Airflow | Workflow orchestration and task dependencies |
| dbt Core | SQL-based transformations and data testing |
| DuckDB | Analytical database for dbt models |
| Parquet | Columnar data storage |
| Docker & Docker Compose | Containerized execution environment |
| PostgreSQL | Airflow metadata database |
| Redis | Airflow Celery message broker |
| Git & GitHub | Version control |

## Data Pipeline

### 1. Data Ingestion — Bronze

A Python ingestion script downloads the January 2025 NYC TLC Yellow Taxi Parquet dataset.

- Retrieves the source dataset programmatically.
- Stores the original data in the Bronze layer.
- Skips the download when the local source file already exists.

### 2. Data Cleaning — Silver

PySpark processes the Bronze dataset and applies data-quality rules.

Transformations include:

- Removing duplicate records.
- Filtering records with missing pickup or drop-off timestamps.
- Calculating trip duration in minutes.
- Removing trips with non-positive distances or durations.
- Filtering records with negative fare amounts.

The resulting cleaned dataset is stored in Parquet format in the Silver layer.

### 3. Analytical Aggregations — Gold

PySpark generates three analytical datasets:

| Dataset | Aggregation |
|---|---|
| `hour
