
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project"
DBT_DIR = f"{PROJECT_DIR}/nyc_taxi_dbt"

default_args = {
    "owner": "nyc-taxi-project",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="nyc_taxi_etl_pipeline",
    description="End-to-end NYC Taxi data engineering pipeline with PySpark, Airflow, and dbt",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["nyc-taxi", "pyspark", "etl", "dbt"],
) as dag:

    download_data = BashOperator(
        task_id="download_taxi_data",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/ingestion/download_taxi_data.py"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/transformation/bronze_to_silver.py"
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/transformation/silver_to_gold.py"
        ),
    )

    run_data_quality_tests = BashOperator(
        task_id="run_data_quality_tests",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python tests/test_data_quality.py"
        ),
    )

    dbt_run_models = BashOperator(
        task_id="dbt_run_models",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run --profiles-dir profiles "
            "--select stg_taxi_trips mart_hourly_demand "
            "mart_daily_demand mart_zone_demand"
        ),
    )

    dbt_test_models = BashOperator(
        task_id="dbt_test_models",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test --profiles-dir profiles "
            "--select stg_taxi_trips mart_hourly_demand "
            "mart_daily_demand mart_zone_demand"
        ),
    )

    (
        download_data
        >> bronze_to_silver
        >> silver_to_gold
        >> run_data_quality_tests
        >> dbt_run_models
        >> dbt_test_models
    )
