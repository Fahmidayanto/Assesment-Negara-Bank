"""
Airflow 3.4 DAG — NegaraBank Hybrid Gold Layer (MinIO Lakehouse + PostgreSQL OJK Mart).

- Path A (Gold MinIO Lakehouse — Q3h): ephemeral Spark containers via `DockerOperator`.
- Path B (Gold Regulatory Mart — Q2d/e/f): selective Silver->PG publish via `DockerOperator`
  followed by native `SQLExecuteQueryOperator` (`negarabank_postgres`).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

from _spark_operator import (
    SILVER_READY_ASSET,
    alert_engineer_after_max_retries,
    build_spark_docker_task,
    resolve_business_date,
)


def _postgres_gold_task(task_id: str, sql_cmd: str) -> SQLExecuteQueryOperator:
    """Factory executing a PostgreSQL Gold refresh natively via Airflow Connection."""
    return SQLExecuteQueryOperator(
        task_id=task_id,
        conn_id="negarabank_postgres",
        sql=sql_cmd,
        autocommit=True,
        execution_timeout=timedelta(minutes=20),
    )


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
    dag_id="negarabank_gold_reporting",
    description="Nightly Hybrid Gold DAG: MinIO Clickstream Gold (DockerOperator) + PostgreSQL OJK Mart (SQLExecuteQueryOperator)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=[SILVER_READY_ASSET],  # Data-aware trigger immediately after Silver finishes
    catchup=False,
    max_active_runs=1,
    tags=["negarabank", "gold", "ojk", "regulatory", "clickstream"],
) as dag:
    start = PythonOperator(
        task_id="resolve_business_date",
        python_callable=resolve_business_date,
    )
    end = EmptyOperator(task_id="end_gold_reporting")
    biz_date = "{{ ti.xcom_pull(task_ids='resolve_business_date') }}"

    # Path A: Gold Lakehouse MinIO (Q3h — Big Data Clickstream Analytics)
    gold_minio_tasks = [
        build_spark_docker_task(
            "gold_app_session_analytics",
            "pipelines/gold/app_session_analytics.py",
            extra_args=f"--event-date {biz_date}",
            driver_mem="2g",
        ),
        build_spark_docker_task(
            "gold_customer_engagement_metrics",
            "pipelines/gold/customer_engagement_metrics.py",
            extra_args=f"--snapshot-date {biz_date}",
            driver_mem="2g",
        ),
    ]

    # Path B: Selective Silver -> PostgreSQL + Gold Regulatory Mart (Q2d/e/f)
    publish_silver_tasks = [
        build_spark_docker_task(
            "publish_silver_account_snapshots",
            "pipelines/silver/publish_silver_to_postgres.py",
            extra_args=f"--table account_snapshots --snapshot-date {biz_date}",
            driver_mem="2g",
        ),
        build_spark_docker_task(
            "publish_silver_customers",
            "pipelines/silver/publish_silver_to_postgres.py",
            extra_args="--table customers",
        ),
        build_spark_docker_task(
            "publish_silver_credit_scores",
            "pipelines/silver/publish_silver_to_postgres.py",
            extra_args="--table credit_scores",
        ),
        build_spark_docker_task(
            "publish_silver_transactions",
            "pipelines/silver/publish_silver_to_postgres.py",
            extra_args="--table transactions",
            driver_mem="2g",
        ),
    ]

    build_merchant_locations = build_spark_docker_task(
        "build_silver_merchant_locations",
        "pipelines/silver/publish_silver_to_postgres.py",
        extra_args="--table merchant_locations",
    )

    refresh_gold_postgres_tasks = [
        _postgres_gold_task(
            "refresh_gold_dwh_star_schema",
            f"CALL gold.refresh_dwh_star_schema('{biz_date}');",
        ),
        _postgres_gold_task(
            "refresh_gold_health_incremental",
            f"CALL gold.refresh_customer_health_incremental('{biz_date}');",
        ),
        _postgres_gold_task(
            "refresh_gold_fraud_alerts",
            "REFRESH MATERIALIZED VIEW gold.fraud_detection_alerts;",
        ),
    ]

    start >> gold_minio_tasks >> end
    start >> publish_silver_tasks >> build_merchant_locations >> refresh_gold_postgres_tasks >> end
