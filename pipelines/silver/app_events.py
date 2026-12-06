"""
Silver Layer Pipeline — Cleansed & Deduplicated Clickstream Events (`silver.app_events`).

Incremental by `--event-date YYYY-MM-DD` (or `--all-dates` for initial backfill):
- Reads target `event_day` partition(s) from `s3a://<bronze>/app_events`
- Deduplicates on `(event_day, event_id)`, standardizes `device_type` & `event_type`
- Validates non-null keys and idempotently overwrites `event_day` partitions
  in `s3a://<silver>/app_events`.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from pipelines.common.spark_utils import (  # noqa: E402
    build_spark_session,
    configure_logging,
    require_env,
)

logger = configure_logging("negarabank.silver_app_events")


def transform_app_events(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate clickstream events and standardize categorical columns."""
    dedup_win = (
        Window.partitionBy("event_day", "event_id")                             # ──┐ Deduplikasi hemat RAM
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ per hari + event_id
    )

    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per PK
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))         #   │ Standardisasi event
        .withColumn("device_type", F.upper(F.trim(F.col("device_type"))))       #   │ Standardisasi device
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "event_day",
        "event_id",
        "customer_id",
        "event_timestamp",
        "event_type",
        "screen_name",
        "session_id",
        "device_type",
        "app_version",
        "_run_id",
        "_processed_at",
    )


def validate_app_events(silver_df: DataFrame) -> dict:
    """Enforce Silver DQ gates: unique event_id and zero NULL mandatory keys."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("event_id").alias("distinct_events"),
        F.sum(
            F.when(F.col("event_id").isNull() | F.col("customer_id").isNull(), F.lit(1)).otherwise(
                F.lit(0)
            )
        ).alias("null_keys"),
    ).collect()[0]

    if stats["distinct_events"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate event_id in silver.app_events.")
    if (stats["null_keys"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: found {stats['null_keys']} NULL key rows.")

    return {"records_processed": int(stats["total_rows"])}


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Run Silver app_events pipeline (incremental daily or full backfill)."
    )
    parser.add_argument("--event-date", help="Single target event date (YYYY-MM-DD).")
    parser.add_argument("--all-dates", action="store_true", help="Full historical backfill.")
    args = parser.parse_args(argv)
    if bool(args.event_date) == bool(args.all_dates):
        parser.error("Specify exactly one of --event-date or --all-dates.")
    return args


def main(argv: Optional[List[str]] = None) -> int:
    """Run Bronze -> Silver app_events pipeline."""
    args = parse_args(argv)
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    start_ts = time.perf_counter()

    if args.event_date:
        target_dt = datetime.strptime(args.event_date, "%Y-%m-%d").date()
        scope_label = target_dt.isoformat()
        run_id = f"evts-{scope_label}-{uuid.uuid4().hex[:8]}"
    else:
        target_dt = None
        scope_label = "all_dates"
        run_id = f"evts-backfill-{uuid.uuid4().hex[:8]}"

    spark = build_spark_session("negarabank-silver-app-events")
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/app_events")     # Baca Bronze app_events
        if target_dt is not None:
            bronze_df = bronze_df.filter(                                       # ──┐ Prune 1 hari saja
                F.col("event_day") == F.lit(target_dt.isoformat()).cast("date") #   │ (incremental harian)
            )                                                                   # ──┘

        silver_df = transform_app_events(bronze_df, run_id)                     # Transform & dedup
        dq = validate_app_events(silver_df)                                     # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/app_events"
        (
            silver_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Dynamic partition
            .partitionBy("event_day")                                           #   │ overwrite per hari
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | scope=%s | records=%d | duration=%.2fs | path=%s",
            run_id,
            scope_label,
            dq["records_processed"],
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
