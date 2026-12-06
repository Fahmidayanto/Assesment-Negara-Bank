"""
Shared Cross-Layer PySpark Utilities (Bronze, Silver, and Gold).

Centralizes environment validation (`require_env`), structured logging
(`configure_logging`), and SparkSession construction (`build_spark_session`)
with S3A MinIO, Adaptive Query Execution, dynamic partition overwrite, and
optional OpenLineage column-level lineage (Soal 3i).
"""

from __future__ import annotations

import logging
import os
from typing import Optional

from pyspark.sql import SparkSession


def configure_logging(logger_name: str, level: int = logging.INFO) -> logging.Logger:
    """Configure consistent structured logging and return a named logger."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    return logging.getLogger(logger_name)


def require_env(name: str) -> str:
    """Fetch a mandatory environment variable or fail fast (no hardcoded secrets)."""
    value = os.getenv(name)
    if not value:
        raise EnvironmentError(f"Missing required environment variable: {name}")
    return value


def build_spark_session(
    app_name: str,
    dynamic_overwrite: bool = True,
    shuffle_partitions: Optional[str] = None,
) -> SparkSession:
    """Create a production SparkSession with S3A MinIO and optional OpenLineage."""
    endpoint = require_env("MINIO_ENDPOINT")
    access_key = require_env("AWS_ACCESS_KEY_ID")
    secret_key = require_env("AWS_SECRET_ACCESS_KEY")
    parts = shuffle_partitions or os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8")

    # Bangun SparkSession terpusat untuk semua layer Medallion tanpa hardcode secret
    builder = (
        SparkSession.builder                                                    # ──┐
        .appName(app_name)                                                      #   │ Konfigurasi inti Spark
        .config("spark.sql.adaptive.enabled", "true")                           #   │ AQE & shuffle partitions
        .config("spark.sql.shuffle.partitions", parts)                          #   │
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)                       #   │ Koneksi S3A MinIO
        .config("spark.hadoop.fs.s3a.access.key", access_key)                   #   │ kredensial via env
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)                   #   │
        .config("spark.hadoop.fs.s3a.path.style.access", "true")                # ──┘
    )

    if dynamic_overwrite:
        builder = builder.config(
            "spark.sql.sources.partitionOverwriteMode",                         # ──┐ Idempotent overwrite
            "dynamic",                                                          # ──┘ per partisi tanggal
        )

    # Integrasi Column-Level Lineage (Soal 3i) — aktif saat OPENLINEAGE_ENABLED=true
    if os.getenv("OPENLINEAGE_ENABLED", "false").lower() == "true":
        ol_url = require_env("OPENLINEAGE_URL")
        ol_ns = os.getenv("OPENLINEAGE_NAMESPACE", "negarabank-prod")
        builder = (
            builder                                                             # ──┐
            .config(                                                            #   │ Listener OpenLineage
                "spark.extraListeners",                                         #   │ untuk column-level
                "io.openlineage.spark.agent.OpenLineageSparkListener",          #   │ lineage end-to-end
            )                                                                   #   │ (Soal 3i)
            .config("spark.openlineage.transport.type", "http")                 #   │
            .config("spark.openlineage.transport.url", ol_url)                  #   │
            .config("spark.openlineage.namespace", ol_ns)                       # ──┘
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")                                      # Kurangi noise log JVM
    return spark
