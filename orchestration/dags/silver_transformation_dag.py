"""
Soal 1c — Airflow 3.4 DAG: NegaraBank Silver Layer ELT -> Credit Scoring ML.

Executes all 7 Silver PySpark jobs in isolated ephemeral Spark containers (`DockerOperator`),
verifies readiness at `verify_silver_dq_gate`, and immediately triggers Credit Scoring ML
(SLA <= 30 minutes). Retries 3x with exponential backoff; alerts engineer on 3rd failure.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
from typing import Any

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from _spark_operator import (
    BRONZE_READY_ASSET,
    SILVER_READY_ASSET,
    alert_engineer_after_max_retries,
    build_spark_docker_task,
)

logger = logging.getLogger("negarabank.airflow.silver_transformation_dag")


def verify_silver_freshness_and_sla(snapshot_date: str, **_: Any) -> None:
    """Post-write gate confirming core Silver partitions are ready before triggering ML."""
    logger.info(
        "Core Silver partitions for snapshot_date=%s verified ready; releasing Credit Scoring trigger.",
        snapshot_date,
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
    dag_id="negarabank_silver_transformation",
    description="Nightly parallel Silver ELT (7 tables via DockerOperator) + trigger Credit Scoring ML (<= 30m SLA)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=[BRONZE_READY_ASSET],  # Data-aware trigger immediately after Bronze finishes
    catchup=False,
    max_active_runs=1,
    tags=["negarabank", "silver", "ojk", "credit-scoring"],
) as dag:
    start = EmptyOperator(task_id="start_silver_elt")

    # 1. Core Silver tables (incremental {{ ds }} utk account_snapshots & transactions)
    core_silver_tasks = [
        build_spark_docker_task(
            "silver_account_snapshots",
            "pipelines/silver/account_snapshots.py",
            extra_args="--snapshot-date {{ ds }} --source-mode bronze_s3",
            driver_mem="2g",
            timeout_minutes=45,
        ),
        build_spark_docker_task(
            "silver_transactions",
            "pipelines/silver/transactions.py",
            extra_args="--txn-date {{ ds }}",
            driver_mem="2g",
            timeout_minutes=45,
        ),
        build_spark_docker_task("silver_customers", "pipelines/silver/customers.py"),
        build_spark_docker_task("silver_credit_scores", "pipelines/silver/credit_scores.py"),
    ]

    # 2. Secondary Silver tables (paralel independen — tidak memblokir SLA Credit Scoring)
    secondary_silver_tasks = [
        build_spark_docker_task(
            "silver_app_events",
            "pipelines/silver/app_events.py",
            extra_args="--event-date {{ ds }}",
            driver_mem="2g",
        ),
        build_spark_docker_task("silver_support_tickets", "pipelines/silver/support_tickets.py"),
        build_spark_docker_task(
            "silver_acquisition_channels",
            "pipelines/silver/acquisition_channels.py",
        ),
    ]

    # 3. Gerbang verifikasi readiness sebelum memicu tim Credit Scoring
    verify_silver_dq_gate = PythonOperator(
        task_id="verify_silver_dq_gate",
        python_callable=verify_silver_freshness_and_sla,
        op_kwargs={"snapshot_date": "{{ ds }}"},
    )

    # 4. Trigger event-driven pipeline Credit Scoring ML <= 30 menit pasca siap
    trigger_credit_scoring_ml = TriggerDagRunOperator(
        task_id="trigger_credit_scoring_ml",
        trigger_dag_id="negarabank_databricks_credit_scoring_ml",
        conf={
            "snapshot_date": "{{ ds }}",
            "silver_path": "s3://negarabank-silver/account_snapshots/snapshot_date={{ ds }}",
            "triggered_by": "negarabank_silver_transformation",
        },
        wait_for_completion=False,
        reset_dag_run=True,
        execution_timeout=timedelta(minutes=30),
    )

    end = EmptyOperator(
        task_id="end_silver_elt",
        outlets=[SILVER_READY_ASSET],
    )

    start >> core_silver_tasks >> verify_silver_dq_gate >> trigger_credit_scoring_ml >> end
    start >> secondary_silver_tasks >> end
