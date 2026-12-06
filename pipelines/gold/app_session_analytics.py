"""
Gold Lakehouse Pipeline (MinIO) — App Session Analytics (`gold.app_session_analytics`).

Supports Question 3h (large-scale clickstream analytics on S3/MinIO Lakehouse):
- Reads cleansed `s3a://<silver>/app_events` (incremental `--event-date` or `--all-dates`)
- Aggregates session volume, active users, transaction funnel counts, and conversion rate
  per `(event_day, device_type, screen_name)`
- Idempotently writes partitioned Parquet to `s3a://<gold>/app_session_analytics`.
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

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from pipelines.common.spark_utils import (  # noqa: E402
    build_spark_session,
    configure_logging,
    require_env,
)

logger = configure_logging("negarabank.gold_app_session_analytics")


def build_app_session_analytics(events_df: DataFrame, run_id: str) -> DataFrame:
    """Aggregate clickstream events into daily session & funnel conversion metrics."""
    gold_df = (
        events_df                                                               # ──┐
        .groupBy("event_day", "device_type", "screen_name")                     #   │ Agregasi per hari,
        .agg(                                                                   #   │ device, dan screen
            F.count("event_id").alias("total_events"),                          #   │ Total interaksi
            F.countDistinct("customer_id").alias("unique_customers"),           #   │ Active users (DAU)
            F.countDistinct("session_id").alias("unique_sessions"),             #   │ Total sesi unik
            F.sum(                                                              #   │ Funnel: inisiasi trx
                F.when(F.col("event_type") == "transaction_initiated", 1).otherwise(0)
            ).alias("txn_initiated_count"),                                     #   │
            F.sum(                                                              #   │ Funnel: payment sukses
                F.when(F.col("event_type") == "payment_complete", 1).otherwise(0)
            ).alias("payment_complete_count"),                                  #   │
        )                                                                       #   │
        .withColumn(                                                            #   │ Rasio konversi funnel
            "payment_conversion_rate",                                          #   │ (aman dari div-by-0)
            F.round(                                                            #   │
                F.when(                                                         #   │
                    F.col("txn_initiated_count") > 0,                           #   │
                    F.col("payment_complete_count") / F.col("txn_initiated_count"),
                ).otherwise(F.lit(0.0)),                                        #   │
                4,                                                              #   │
            ),                                                                  #   │
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )
    return gold_df


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Build Gold MinIO `app_session_analytics` from Silver `app_events`."
    )
    parser.add_argument("--event-date", help="Single target event date (YYYY-MM-DD).")
    parser.add_argument("--all-dates", action="store_true", help="Full backfill mode.")
    args = parser.parse_args(argv)
    if bool(args.event_date) == bool(args.all_dates):
        parser.error("Specify exactly one of --event-date or --all-dates.")
    return args


def main(argv: Optional[List[str]] = None) -> int:
    """Run Silver -> Gold MinIO app_session_analytics pipeline."""
    args = parse_args(argv)
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    gold_bucket = os.getenv("S3_BUCKET_GOLD", "negarabank-gold")
    start_ts = time.perf_counter()

    if args.event_date:
        target_dt = datetime.strptime(args.event_date, "%Y-%m-%d").date()
        scope = target_dt.isoformat()
        run_id = f"gold-sess-{scope}-{uuid.uuid4().hex[:8]}"
    else:
        target_dt = None
        scope = "all_dates"
        run_id = f"gold-sess-all-{uuid.uuid4().hex[:8]}"

    spark = build_spark_session("negarabank-gold-app-session-analytics")
    try:
        events_df = spark.read.parquet(f"s3a://{silver_bucket}/app_events")     # Baca Silver app_events
        if target_dt is not None:
            events_df = events_df.filter(                                       # ──┐ Prune 1 hari saja
                F.col("event_day") == F.lit(target_dt.isoformat()).cast("date") #   │ (incremental harian)
            )                                                                   # ──┘

        gold_df = build_app_session_analytics(events_df, run_id).cache()        # Agregasi Gold
        row_count = gold_df.count()
        if row_count <= 0:
            raise RuntimeError(f"DQ FAILED: gold.app_session_analytics empty for scope={scope}.")

        target_path = f"s3a://{gold_bucket}/app_session_analytics"
        (
            gold_df.write                                                       # ──┐
            .mode("overwrite")                                                  #   │ Dynamic partition
            .partitionBy("event_day")                                           #   │ overwrite per hari
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | scope=%s | records=%d | duration=%.2fs | path=%s",
            run_id,
            scope,
            row_count,
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
