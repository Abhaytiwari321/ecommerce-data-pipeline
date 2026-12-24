"""Airflow DAG: daily run of the Olist e-commerce pipeline.

extract -> silver -> quality_silver -> gold -> quality_gold -> [load_postgres, load_duckdb]

Each task calls one step of pipeline/run_pipeline.py, so the same code runs locally,
in tests and in Airflow. A failed critical data-quality check fails its task and
stops everything downstream, so bad data never reaches the warehouse.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.getenv("PIPELINE_ROOT", "/opt/airflow/project")

default_args = {
    "owner": "abhay",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="olist_ecommerce_pipeline",
    description="Olist e-commerce ETL: bronze -> silver -> gold star schema -> PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "pyspark", "postgres"],
) as dag:

    def step(name: str, extra: str = "") -> BashOperator:
        return BashOperator(
            task_id=name,
            bash_command=f"cd {PROJECT_DIR} && python -m pipeline.run_pipeline --step {name} {extra}",
            env={**os.environ, "PIPELINE_ROOT": PROJECT_DIR},
        )

    extract = step("extract", "--ingest-date {{ ds }}")
    silver = step("silver")
    quality_silver = step("quality_silver")
    gold = step("gold")
    quality_gold = step("quality_gold")
    load_postgres = step("load_postgres")
    load_duckdb = step("load_duckdb")

    extract >> silver >> quality_silver >> gold >> quality_gold >> [load_postgres, load_duckdb]
