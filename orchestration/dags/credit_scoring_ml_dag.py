"""
Soal 1c — Downstream ML Credit Scoring Consumer DAG (`negarabank_databricks_credit_scoring_ml`).

Triggered event-driven by `negarabank_silver_transformation` immediately after
`verify_silver_dq_gate` confirms Silver readiness. Measures end-to-end SLA latency
from `ready_at` to ML intake and asserts compliance with the <= 30 minutes (1800 s) SLA.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from typing import Any

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator

from _spark_operator import alert_engineer_after_max_retries, resolve_business_date

logger = logging.getLogger("negarabank.airflow.credit_scoring_ml")

SLA_MAX_SECONDS = 1800  # 30 minutes SLA from Silver readiness to ML consumption


def consume_silver_snapshot_for_ml(**context: Any) -> dict[str, Any]:
    """Validate Silver snapshot availability and verify <= 30-minute SLA latency."""
    dag_run = context.get("dag_run")
    conf = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
    snap_date = str(conf.get("snapshot_date") or resolve_business_date(**context))
    silver_path = str(
        conf.get("silver_path")
        or f"s3://negarabank-silver/account_snapshots/snapshot_date={snap_date}"
    )
    ready_at_raw = conf.get("ready_at")

    hook = PostgresHook(postgres_conn_id="negarabank_postgres")
    row = hook.get_first(
        "SELECT COUNT(*) FROM silver.account_snapshots WHERE snapshot_date = %s::DATE;",
        parameters=(snap_date,),
    )
    row_count = int(row[0]) if row else 0
    if row_count <= 0:
        raise ValueError(
            f"ML Credit Scoring intake FAILED: 0 rows found for snapshot_date={snap_date}"
        )

    consumed_at = datetime.now(timezone.utc)
    latency_sec = 0.0
    if ready_at_raw:
        ready_dt = datetime.fromisoformat(str(ready_at_raw))
        if ready_dt.tzinfo is None:
            ready_dt = ready_dt.replace(tzinfo=timezone.utc)
        latency_sec = round((consumed_at - ready_dt).total_seconds(), 3)
        if latency_sec > SLA_MAX_SECONDS:
            raise TimeoutError(
                f"SLA BREACH: ML intake latency {latency_sec}s > {SLA_MAX_SECONDS}s for {snap_date}"
            )

    result = {
        "snapshot_date": snap_date,
        "silver_path": silver_path,
        "records_available": row_count,
        "sla_latency_seconds": latency_sec,
        "sla_compliant": latency_sec <= SLA_MAX_SECONDS,
    }
    logger.info("ML_CREDIT_SCORING_INTAKE_SUCCESS | %s", result)
    return result


default_args = {
    "owner": "ml-credit-scoring",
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
    dag_id="negarabank_databricks_credit_scoring_ml",
    description="Event-driven Credit Scoring ML consumer (triggered by Silver DQ gate, SLA <= 30m)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["negarabank", "ml", "credit-scoring", "sla-30m"],
) as dag:
    consume_ml = PythonOperator(
        task_id="consume_silver_snapshot_for_ml",
        python_callable=consume_silver_snapshot_for_ml,
    )
