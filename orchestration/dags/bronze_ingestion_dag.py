"""
Airflow 3.4 DAG — NegaraBank Bronze Layer Ingestion (7 Tables -> MinIO S3 Parquet).

Executes each Bronze PySpark script inside an isolated ephemeral Spark container
(`DockerOperator` -> production equivalent: `SparkKubernetesOperator` / `DatabricksRunNowOperator`).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

from _spark_operator import (
    BRONZE_READY_ASSET,
    alert_engineer_after_max_retries,
    build_spark_docker_task,
    resolve_business_date,
)


def publish_bronze_ready_asset(outlet_events: Any = None, **context: Any) -> dict[str, str]:
    """Attach business snapshot_date & ready_at metadata to BRONZE_READY_ASSET."""
    snap_date = resolve_business_date(**context)
    ready_at = datetime.now(timezone.utc).isoformat()
    meta = {"snapshot_date": snap_date, "ready_at": ready_at}
    if outlet_events is not None:
        outlet_events[BRONZE_READY_ASSET].extra = meta
    return meta

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,  # 1 percobaan awal + 2 retry = 3 total percobaan sebelum alert engineer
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

    end = PythonOperator(
        task_id="end_bronze_ingestion",
        python_callable=publish_bronze_ready_asset,
        outlets=[BRONZE_READY_ASSET],
    )

    start >> bronze_tasks >> end
