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
| `hourly_demand` | Trip demand by pickup date and hour |
| `daily_metrics` | Daily trip counts and average trip metrics |
| `zone_demand` | Trip demand by pickup taxi zone |

These outputs provide structured datasets for downstream analysis and reporting.

### 4. SQL Transformations — dbt

dbt and DuckDB provide a second transformation workflow using SQL.

**Staging model**
- `stg_taxi_trips`: Reads cleaned Silver Parquet data, standardizes column names, and selects relevant trip attributes.

**Mart models**
- `mart_hourly_demand`
- `mart_daily_demand`
- `mart_zone_demand`

The mart models generate analytical metrics including trip volumes, average trip distance, average duration, and fare revenue.

The dbt outputs were validated against the corresponding PySpark Gold datasets to confirm consistency.

## Workflow Orchestration

Apache Airflow orchestrates the complete pipeline through six dependent tasks:

1. `download_taxi_data` — downloads the source dataset.
2. `bronze_to_silver` — cleans and transforms raw data using PySpark.
3. `silver_to_gold` — generates analytical aggregations.
4. `run_data_quality_tests` — executes Python data-quality checks.
5. `dbt_run_models` — builds the dbt staging and mart models.
6. `dbt_test_models` — runs dbt data tests.

The dependency structure ensures that downstream transformations and tests execute only after their prerequisite tasks succeed.

The complete six-task DAG was executed successfully in Airflow.

## Data Quality & Validation

Data quality is incorporated into both the PySpark and dbt workflows.

**Python data-quality checks**
- Duplicate record validation.
- Missing pickup timestamp validation.
- Invalid trip distance validation.
- Reconciliation of Gold and Silver trip counts.

**dbt data tests**
- Not-null constraints.
- Uniqueness constraints.
- Positive-value validation for trip counts.

**Cross-platform validation**

The dbt analytical outputs were compared against the corresponding PySpark Gold datasets:

| Validation | Result |
|---|---:|
| Hourly aggregation records compared | 748 |
| Matching hourly trip counts | 748 / 748 |
| Daily aggregation records compared | 33 |
| Matching daily trip counts | 33 / 33 |
| Zone aggregation records compared | 259 |
| Matching zone trip counts | 259 / 259 |
| Selected dbt tests passed | 12 / 12 |

All compared aggregation counts matched.

## Results

Processing the January 2025 dataset produced the following results:

| Metric | Records |
|---|---:|
| Original Bronze records | 3,475,226 |
| Cleaned Silver records | 3,253,310 |
| Records removed during cleaning | 221,916 |
| Percentage removed | 6.39% |

**Gold layer outputs**

| Dataset | Records |
|---|---:|
| Hourly demand | 748 |
| Daily metrics | 33 |
| Zone demand | 259 |

The final pipeline successfully completed all six Airflow tasks, including the dbt model execution and testing stages.

## Repository Structure

```text
nyc-taxi-data-platform/
│
├── dags/
│   └── nyc_taxi_pipeline.py
│
├── src/
│   ├── ingestion/
│   │   └── download_taxi_data.py
│   │
│   └── transformation/
│       ├── bronze_to_silver.py
│       └── silver_to_gold.py
│
├── tests/
│   └── test_data_quality.py
│
├── nyc_taxi_dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_taxi_trips.sql
│   │   │
│   │   └── marts/
│   │       ├── mart_hourly_demand.sql
│   │       ├── mart_daily_demand.sql
│   │       ├── mart_zone_demand.sql
│   │       └── schema.yml
│   │
│   ├── profiles/
│   │   └── profiles.yml
│   │
│   ├── tests/
│   │   └── generic/
│   │       └── positive_values.sql
│   │
│   └── dbt_project.yml
│
├── Dockerfile
├── docker-compose.yaml
├── .gitignore
└── README.md
```

Runtime data, generated databases, logs, and local environment files are excluded from version control.

## Running the Project

### Prerequisites

- Docker Desktop with Docker Compose
- WSL2 with Ubuntu (for the documented development environment)
- Git

### 1. Clone the repository

```bash
git clone https://github.com/I-k31/nyc-taxi-data-platform.git

cd nyc-taxi-data-platform
```

### 2. Configure environment variables

Create a local `.env` file containing the Airflow user ID and a Fernet key:

```bash
printf "AIRFLOW_UID=%s\nFERNET_KEY=%s\n" \
"$(id -u)" \
"$(python -c 'import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())')" \
> .env
```

Keep this file private. It is excluded from Git.

### 3. Build the Airflow image

```bash
docker compose build
```

The custom image includes Java, PySpark, and the dbt DuckDB adapter.

### 4. Initialize Airflow

```bash
docker compose up airflow-init
```

### 5. Start the services

```bash
docker compose up -d
```

Check service health:

```bash
docker compose ps
```

### 6. Access the Airflow interface

Open:

```text
http://localhost:8080
```

For the default local Airflow configuration, the initial credentials are:

- Username: `airflow`
- Password: `airflow`

Find `nyc_taxi_etl_pipeline` in the DAG list and trigger a run.

The DAG executes ingestion, transformations, Python data-quality checks, dbt model builds, and dbt tests in sequence.

## Data Source

NYC Taxi & Limousine Commission (TLC) — Yellow Taxi Trip Records, January 2025.

[Download the January 2025 source dataset](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet)

## Project Scope

This implementation processes a single monthly dataset and runs within a local Docker-based environment. It demonstrates batch ingestion, layered data storage, data transformation, SQL modelling, workflow orchestration, and data validation.

The project is a portfolio implementation rather than a production deployment. Cloud storage, automated monthly ingestion, and production monitoring are potential future extensions.

## Author

**Izan K.**

Mathematics & Statistics student interested in data engineering, analytics engineering, and data science.

- GitHub: [I-k31](https://github.com/I-k31)
- Project: [NYC Taxi Data Engineering Platform](https://github.com/I-k31/nyc-taxi-data-platform)
