"""
Soal 1c — Airflow 3.4 DAG: NegaraBank Silver Layer ELT -> Credit Scoring ML.

Executes all 7 Silver PySpark jobs in isolated ephemeral Spark containers (`DockerOperator`),
verifies readiness at `verify_silver_dq_gate`, and immediately triggers Credit Scoring ML
(SLA <= 30 minutes). Retries 3x with exponential backoff; alerts engineer on 3rd failure.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from typing import Any

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from _spark_operator import (
    BRONZE_READY_ASSET,
    SILVER_READY_ASSET,
    alert_engineer_after_max_retries,
    build_spark_docker_task,
    resolve_business_date,
)

logger = logging.getLogger("negarabank.airflow.silver_transformation_dag")


def verify_silver_freshness_and_sla(snapshot_date: str, **_: Any) -> str:
    """
    Post-write readiness gate: verifies silver.account_snapshots partition rows > 0
    in PostgreSQL before releasing Credit Scoring ML trigger, and returns `ready_at`.
    """
    hook = PostgresHook(postgres_conn_id="negarabank_postgres")
    row = hook.get_first(
        "SELECT COUNT(*) FROM silver.account_snapshots WHERE snapshot_date = %s::DATE;",
        parameters=(snapshot_date,),
    )
    row_count = int(row[0]) if row else 0
    if row_count <= 0:
        raise ValueError(
            f"Silver readiness gate FAILED: 0 rows in silver.account_snapshots for snapshot_date={snapshot_date}"
        )
    ready_at = datetime.now(timezone.utc).isoformat()
    logger.info(
        "Silver DQ gate PASSED: snapshot_date=%s | rows=%d | ready_at=%s",
        snapshot_date,
        row_count,
        ready_at,
    )
    return ready_at


def publish_silver_ready_asset(
    snapshot_date: str,
    ready_at: str,
    outlet_events: Any = None,
    **_: Any,
) -> dict[str, str]:
    """Attach snapshot_date, silver_path, and ready_at metadata to SILVER_READY_ASSET."""
    meta = {
        "snapshot_date": snapshot_date,
        "silver_path": f"s3://negarabank-silver/account_snapshots/snapshot_date={snapshot_date}",
        "ready_at": ready_at,
    }
    if outlet_events is not None:
        outlet_events[SILVER_READY_ASSET].extra = meta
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
    dag_id="negarabank_silver_transformation",
    description="Nightly parallel Silver ELT (7 tables via DockerOperator) + trigger Credit Scoring ML (<= 30m SLA)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=[BRONZE_READY_ASSET],  # Data-aware trigger immediately after Bronze finishes
    catchup=False,
    max_active_runs=1,
    tags=["negarabank", "silver", "ojk", "credit-scoring"],
) as dag:
    start = PythonOperator(
        task_id="resolve_business_date",
        python_callable=resolve_business_date,
    )

    biz_date = "{{ ti.xcom_pull(task_ids='resolve_business_date') }}"

    # 1. Core Silver tables (incremental business date dari Asset metadata / conf / ds)
    core_silver_tasks = [
        build_spark_docker_task(
            "silver_account_snapshots",
            "pipelines/silver/account_snapshots.py",
            extra_args=f"--snapshot-date {biz_date} --source-mode bronze_s3",
            driver_mem="2g",
            timeout_minutes=45,
        ),
        build_spark_docker_task(
            "silver_transactions",
            "pipelines/silver/transactions.py",
            extra_args=f"--txn-date {biz_date}",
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
            extra_args=f"--event-date {biz_date}",
            driver_mem="2g",
        ),
        build_spark_docker_task("silver_support_tickets", "pipelines/silver/support_tickets.py"),
        build_spark_docker_task(
            "silver_acquisition_channels",
            "pipelines/silver/acquisition_channels.py",
        ),
    ]

    # 3. Gerbang verifikasi readiness nyata sebelum memicu tim Credit Scoring
    verify_silver_dq_gate = PythonOperator(
        task_id="verify_silver_dq_gate",
        python_callable=verify_silver_freshness_and_sla,
        op_kwargs={"snapshot_date": biz_date},
    )

    # 4. Trigger event-driven pipeline Credit Scoring ML <= 30 menit pasca siap (idempotent run_id)
    trigger_credit_scoring_ml = TriggerDagRunOperator(
        task_id="trigger_credit_scoring_ml",
        trigger_dag_id="negarabank_databricks_credit_scoring_ml",
        trigger_run_id=f"ml_credit_scoring_{biz_date}",
        conf={
            "snapshot_date": biz_date,
            "silver_path": f"s3://negarabank-silver/account_snapshots/snapshot_date={biz_date}",
            "ready_at": "{{ ti.xcom_pull(task_ids='verify_silver_dq_gate') }}",
            "triggered_by": "negarabank_silver_transformation",
        },
        wait_for_completion=False,
        reset_dag_run=True,
        execution_timeout=timedelta(minutes=30),
    )

    end = PythonOperator(
        task_id="end_silver_elt",
        python_callable=publish_silver_ready_asset,
        op_kwargs={
            "snapshot_date": biz_date,
            "ready_at": "{{ ti.xcom_pull(task_ids='verify_silver_dq_gate') }}",
        },
        outlets=[SILVER_READY_ASSET],
    )

    start >> core_silver_tasks >> verify_silver_dq_gate >> trigger_credit_scoring_ml >> end
    start >> secondary_silver_tasks >> end
