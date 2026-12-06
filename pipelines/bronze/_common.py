"""
Shared Bronze Layer Ingestion Utilities (CSV -> MinIO S3 Parquet).

Centralizes SparkSession S3A initialization, explicit schema reading, Bronze
audit metadata columns (_ingested_at, _source_system, _source_file), and
structured telemetry so each per-table script stays clean and DRY.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from pipelines.common.spark_utils import (  # noqa: E402
    build_spark_session as _build_spark_session,
    configure_logging,
    require_env,
)

configure_logging("negarabank.bronze")


@dataclass(frozen=True)
class BronzeTableSpec:
    """Metadata specification for one Bronze table."""

    table_name: str
    filename: str
    source_system: str
    schema: StructType
    partition_source_col: Optional[str] = None
    partition_col: Optional[str] = None


def build_spark_session(table_name: str):
    """Create a SparkSession configured for MinIO S3A via shared spark_utils."""
    return _build_spark_session(
        app_name=f"negarabank-bronze-{table_name}",
        dynamic_overwrite=False,
    )


def parse_bronze_args(table_name: str, argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse standard CLI arguments for a single-table Bronze ingestion script."""
    parser = argparse.ArgumentParser(
        description=f"Ingest {table_name} CSV into MinIO Bronze Parquet."
    )
    parser.add_argument(
        "--source-dir",
        default="/opt/data/source",
        help="Directory containing official CSV files (default: /opt/data/source).",
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze"),
        help="Target MinIO Bronze bucket name.",
    )
    return parser.parse_args(argv)


def run_bronze_ingestion(spec: BronzeTableSpec, argv: Optional[List[str]] = None) -> int:
    """Execute end-to-end Bronze ingestion for a single table specification."""
    logger = logging.getLogger(f"negarabank.bronze.{spec.table_name}")
    args = parse_bronze_args(spec.table_name, argv)
    csv_path = Path(args.source_dir) / spec.filename
    if not csv_path.exists():
        raise FileNotFoundError(f"Source CSV not found: {csv_path}")

    target_path = f"s3a://{args.bucket}/{spec.table_name}"
    start_ts = time.perf_counter()
    spark = build_spark_session(spec.table_name)

    try:
        # Baca CSV dengan explicit StructType (tanpa inferSchema) agar tipe data presisi
        raw_df = (
            spark.read                                                          # ──┐
            .format("csv")                                                      #   │ Baca file CSV mentah
            .option("header", "true")                                           #   │ dengan skema eksplisit
            .option("escape", '"')                                              #   │ (handle JSON quotes)
            .option("quote", '"')                                               #   │
            .schema(spec.schema)                                                #   │
            .load(str(csv_path))                                                # ──┘
        )

        # Tambahkan kolom metadata audit Bronze (raw as-is + lineage metadata)
        bronze_df = (
            raw_df                                                              # ──┐
            .withColumn("_ingested_at", F.current_timestamp())                  #   │ Metadata audit Bronze
            .withColumn("_source_system", F.lit(spec.source_system))            #   │ untuk kepatuhan OJK
            .withColumn("_source_file", F.lit(spec.filename))                   # ──┘
        )

        if spec.partition_col and spec.partition_source_col:
            bronze_df = bronze_df.withColumn(                                   # ──┐ Partisi tanggal
                spec.partition_col,                                             #   │ untuk partition
                F.to_date(F.col(spec.partition_source_col)),                    #   │ pruning incremental
            )                                                                   # ──┘

        writer = (
            bronze_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Parquet writer
            .option("compression", "snappy")                                    # ──┘
        )
        if spec.partition_col:
            writer = writer.partitionBy(spec.partition_col)                     # Partisi per hari

        writer.parquet(target_path)                                             # Tulis ke MinIO Bronze

        written_count = spark.read.parquet(target_path).count()                 # Verifikasi baris MinIO
        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS table=bronze.%s | records=%d | duration=%.2fs | rate=%.1f rec/s | path=%s",
            spec.table_name,
            written_count,
            elapsed,
            written_count / elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()                                                            # Tutup JVM Spark bersih
