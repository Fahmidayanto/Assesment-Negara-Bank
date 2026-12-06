"""
Airflow 3.4 DAG — NegaraBank Bronze Layer Ingestion (7 Tables -> MinIO S3 Parquet).

Executes each Bronze PySpark script inside an isolated ephemeral Spark container
(`DockerOperator` -> production equivalent: `SparkKubernetesOperator` / `DatabricksRunNowOperator`).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

from _spark_operator import (
    BRONZE_READY_ASSET,
    alert_engineer_after_max_retries,
    build_spark_docker_task,
)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": alert_engineer_after_max_retries,
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="negarabank_bronze_ingestion",
    description="Nightly parallel Bronze ingestion (7 official NegaraBank tables -> MinIO S3 via DockerOperator)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="30 17 * * *",  # 00:30 WIB daily (UTC+7)
    catchup=False,
    max_active_runs=1,
    tags=["negarabank", "bronze", "ingestion", "minio"],
) as dag:
    start = EmptyOperator(task_id="start_bronze_ingestion")

    bronze_tasks = [
        build_spark_docker_task("ingest_bronze_customers", "pipelines/bronze/customers.py"),
        build_spark_docker_task("ingest_bronze_accounts", "pipelines/bronze/accounts.py"),
        build_spark_docker_task("ingest_bronze_credit_scores", "pipelines/bronze/credit_scores.py"),
        build_spark_docker_task(
            "ingest_bronze_transactions",
            "pipelines/bronze/transactions.py",
            driver_mem="2g",
        ),
        build_spark_docker_task(
            "ingest_bronze_acquisition_channels",
            "pipelines/bronze/acquisition_channels.py",
        ),
        build_spark_docker_task(
            "ingest_bronze_support_tickets",
            "pipelines/bronze/support_tickets.py",
        ),
        build_spark_docker_task(
            "ingest_bronze_app_events",
            "pipelines/bronze/app_events.py",
            driver_mem="2g",
        ),
    ]

    end = EmptyOperator(
        task_id="end_bronze_ingestion",
        outlets=[BRONZE_READY_ASSET],
    )

    start >> bronze_tasks >> end
