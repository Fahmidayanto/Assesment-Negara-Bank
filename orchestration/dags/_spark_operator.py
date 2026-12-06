"""
Shared Airflow 3.4 Helpers for Ephemeral Spark Execution (`DockerOperator`) & Alerting.

Mirrors production `SparkKubernetesOperator` / `DatabricksRunNowOperator`:
- Each Spark task runs in an isolated ephemeral `negarabank-spark:3.5.3-py311` container
  attached to `negarabank_net`, streams logs to Airflow UI, and auto-removes on success.
- Zero hardcoded credentials: all MinIO/PostgreSQL env vars are forwarded at runtime.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
import urllib.request
from typing import Any, Dict

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import Asset
from docker.types import Mount

logger = logging.getLogger("negarabank.airflow.spark_operator")

# Airflow 3 Data-Aware Scheduling Assets (decoupled Medallion dependencies, zero cron race condition)
BRONZE_READY_ASSET = Asset("s3://negarabank-bronze/ready")
SILVER_READY_ASSET = Asset("s3://negarabank-silver/ready")


def resolve_business_date(**context: Any) -> str:
    """
    Resolve YYYY-MM-DD business date safely across Airflow 3 Asset runs,
    manual `dag_run.conf`, and cron-scheduled runs (Asset runs omit `ds`).
    """
    triggering_events = context.get("triggering_asset_events") or {}
    for events in triggering_events.values():
        if events:
            latest_extra = getattr(events[-1], "extra", None) or {}
            if latest_extra.get("snapshot_date"):
                snap = str(latest_extra["snapshot_date"])
                logger.info("Resolved snapshot_date=%s from triggering Asset metadata.", snap)
                return snap

    dag_run = context.get("dag_run")
    conf = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
    if conf.get("snapshot_date"):
        snap = str(conf["snapshot_date"])
        logger.info("Resolved snapshot_date=%s from dag_run.conf.", snap)
        return snap

    if context.get("ds"):
        snap = str(context["ds"])
        logger.info("Resolved snapshot_date=%s from Airflow ds.", snap)
        return snap

    snap = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    logger.info("Resolved snapshot_date=%s from UTC fallback.", snap)
    return snap


def alert_engineer_after_max_retries(context: Dict[str, Any]) -> None:
    """Alert on-call Data Engineer ONLY on the 3rd failure (1 initial try + 2 retries)."""
    ti = context["task_instance"]
    if ti.try_number <= ti.max_tries:
        logger.warning(
            "Transient failure on %s.%s (attempt %d/%d) — retrying.",
            context["dag"].dag_id,
            ti.task_id,
            ti.try_number,
            ti.max_tries + 1,
        )
        return

    payload = {
        "severity": "CRITICAL",
        "team": "data-engineering-oncall",
        "dag_id": context["dag"].dag_id,
        "task_id": ti.task_id,
        "logical_date": context.get("ds") or resolve_business_date(**context),
        "attempts": ti.try_number,
        "error": str(context.get("exception", "Unknown error"))[:500],
    }
    logger.error("ALERT_ENGINEER_MAX_RETRIES_EXHAUSTED | %s", json.dumps(payload))

    webhook_url = os.getenv("SLACK_ALERT_WEBHOOK_URL")
    if webhook_url:
        req = urllib.request.Request(
            webhook_url,
            data=json.dumps(
                {"text": f"[CRITICAL] {payload['dag_id']}.{payload['task_id']} failed {payload['attempts']}x: {payload}"}
            ).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=10)


def build_spark_docker_task(
    task_id: str,
    script_rel_path: str,
    extra_args: str = "",
    driver_mem: str = "1g",
    executor_mem: str = "1g",
    total_executor_cores: int = 2,
    timeout_minutes: int = 30,
) -> DockerOperator:
    """
    Create an isolated Spark driver container (`DockerOperator`) that submits
    executors to the Spark Standalone Cluster (`spark://spark-master:7077`).

    Production equivalent: `SparkKubernetesOperator` or `DatabricksRunNowOperator`.
    """
    host_proj = os.getenv("HOST_PROJECT_DIR", "D:/Learning-session/mini-project/INSIGNIA")
    host_jars = os.getenv(
        "HOST_SPARK_EXTRA_JARS_DIR",
        "D:/Learning-session/05 - Big Data Compute/Learn Pyspark (Spark Distributed Compute)/docker/apps",
    )
    spark_master = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")

    spark_cmd = (
        f"/opt/spark/bin/spark-submit "
        f"--master {spark_master} "
        f"--deploy-mode client "
        f"--driver-memory {driver_mem} "
        f"--executor-memory {executor_mem} "
        f"--total-executor-cores {total_executor_cores} "
        f"--conf spark.driver.bindAddress=0.0.0.0 "
        f"/opt/workspace/{script_rel_path} {extra_args}"
    ).strip()

    forwarded_env = {
        "MINIO_ENDPOINT": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
        "AWS_REGION": os.getenv("AWS_REGION", "ap-southeast-3"),
        "S3_BUCKET_BRONZE": os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze"),
        "S3_BUCKET_SILVER": os.getenv("S3_BUCKET_SILVER", "negarabank-silver"),
        "S3_BUCKET_GOLD": os.getenv("S3_BUCKET_GOLD", "negarabank-gold"),
        "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "postgres"),
        "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
        "POSTGRES_DB": os.getenv("POSTGRES_DB", "negarabank_dwh"),
        "POSTGRES_USER": os.getenv("POSTGRES_USER", ""),
        "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", ""),
        "SPARK_SQL_SHUFFLE_PARTITIONS": os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"),
        "OPENLINEAGE_ENABLED": os.getenv("OPENLINEAGE_ENABLED", "false"),
    }

    mounts = [
        Mount(target="/opt/workspace", source=host_proj, type="bind", read_only=False),
        Mount(
            target="/opt/data/source",
            source=f"{host_proj}/Source/negarabank/negarabank_dataset",
            type="bind",
            read_only=True,
        ),
        Mount(
            target="/opt/spark/conf/spark-defaults.conf",
            source=f"{host_proj}/infra/spark/spark-defaults.conf",
            type="bind",
            read_only=True,
        ),
        Mount(target="/opt/spark-extra-jars", source=host_jars, type="bind", read_only=True),
    ]

    return DockerOperator(
        task_id=task_id,
        image="negarabank-spark:3.5.3-py311",
        docker_url="unix://var/run/docker.sock",
        network_mode="negarabank_net",
        command=spark_cmd,
        environment=forwarded_env,
        mounts=mounts,
        mount_tmp_dir=False,
        auto_remove="success",
        execution_timeout=timedelta(minutes=timeout_minutes),
    )
