"""
Gold Lakehouse Pipeline (MinIO) — Customer Engagement Metrics (`gold.customer_engagement_metrics`).

Directly implements the Question 3h cross-domain join:
- Joins clickstream behavior (`s3a://<silver>/app_events`) with batch account snapshots
  from Question 1 (`s3a://<silver>/account_snapshots`) and masked customer segment
  (`s3a://<silver>/customers`)
- Outputs per-customer daily engagement & balance metrics partitioned by `snapshot_date`
  into `s3a://<gold>/customer_engagement_metrics`.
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
from pyspark.sql.types import DecimalType

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from pipelines.common.spark_utils import (  # noqa: E402
    build_spark_session,
    configure_logging,
    require_env,
)

logger = configure_logging("negarabank.gold_customer_engagement")


def build_customer_engagement_metrics(
    events_df: DataFrame,
    snapshots_df: DataFrame,
    customers_df: DataFrame,
    snapshot_str: str,
    run_id: str,
) -> DataFrame:
    """Join daily clickstream events with batch account snapshots & customer segments."""
    # 1. Agregasi aktivitas clickstream per nasabah
    event_agg_df = (
        events_df                                                               # ──┐
        .groupBy("customer_id")                                                 #   │ Agregasi event harian
        .agg(                                                                   #   │ per nasabah
            F.count("event_id").alias("daily_event_count"),                     #   │
            F.countDistinct("session_id").alias("daily_session_count"),         #   │
            F.countDistinct("screen_name").alias("distinct_screens_visited"),   #   │
            F.sum(                                                              #   │
                F.when(F.col("event_type") == "payment_complete", 1).otherwise(0)
            ).alias("app_payments_completed"),                                  #   │
        )                                                                       # ──┘
    )

    # 2. Ringkas batch account snapshot dari Soal 1 per nasabah
    acct_agg_df = (
        snapshots_df                                                            # ──┐
        .groupBy("customer_id")                                                 #   │ Agregasi rekening
        .agg(                                                                   #   │ dari Soal 1 per
            F.countDistinct("account_id").alias("total_accounts"),              #   │ nasabah
            F.sum("balance").cast(DecimalType(18, 2)).alias("total_balance"),   #   │
            F.sum("daily_txn_count").alias("batch_daily_txn_count"),            #   │
        )                                                                       # ──┘
    )

    # 3. Join clickstream + batch account snapshot + segmen nasabah (PII sudah ter-mask)
    cust_dim_df = customers_df.select("customer_id", "segment", "kyc_status")   # Dimensi nasabah bersih
    gold_df = (
        acct_agg_df                                                             # ──┐
        .join(event_agg_df, on="customer_id", how="left")                       #   │ Join event + batch
        .join(F.broadcast(cust_dim_df), on="customer_id", how="left")           #   │ Broadcast segmen
        .withColumn("daily_event_count", F.coalesce(F.col("daily_event_count"), F.lit(0)))
        .withColumn("daily_session_count", F.coalesce(F.col("daily_session_count"), F.lit(0)))
        .withColumn(                                                            #   │
            "distinct_screens_visited",                                         #   │
            F.coalesce(F.col("distinct_screens_visited"), F.lit(0)),            #   │
        )                                                                       #   │
        .withColumn(                                                            #   │
            "app_payments_completed",                                           #   │
            F.coalesce(F.col("app_payments_completed"), F.lit(0)),              #   │
        )                                                                       #   │
        .withColumn(                                                            #   │ Klasifikasi tier
            "engagement_tier",                                                  #   │ keaktifan digital
            F.when(F.col("daily_event_count") >= 10, F.lit("HIGH"))             #   │
            .when(F.col("daily_event_count") >= 1, F.lit("MEDIUM"))             #   │
            .otherwise(F.lit("INACTIVE")),                                      #   │
        )                                                                       #   │
        .withColumn("snapshot_date", F.lit(snapshot_str).cast("date"))          #   │ Partisi tanggal
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )
    return gold_df


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Build Gold MinIO `customer_engagement_metrics` (Q3h event + Q1 batch join)."
    )
    parser.add_argument(
        "--snapshot-date",
        required=True,
        help="Target date in YYYY-MM-DD format.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    """Run Silver -> Gold MinIO customer_engagement_metrics pipeline."""
    args = parse_args(argv)
    target_dt = datetime.strptime(args.snapshot_date, "%Y-%m-%d").date()
    snap_str = target_dt.isoformat()
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    gold_bucket = os.getenv("S3_BUCKET_GOLD", "negarabank-gold")
    run_id = f"gold-eng-{snap_str}-{uuid.uuid4().hex[:8]}"
    start_ts = time.perf_counter()

    spark = build_spark_session("negarabank-gold-customer-engagement")
    try:
        # Partition pruning pada kedua sumber Silver (clickstream + batch account snapshot)
        events_df = (
            spark.read.parquet(f"s3a://{silver_bucket}/app_events")             # ──┐ Prune event 1 hari
            .filter(F.col("event_day") == F.lit(snap_str).cast("date"))         # ──┘
        )
        snapshots_df = (
            spark.read.parquet(f"s3a://{silver_bucket}/account_snapshots")      # ──┐ Prune snapshot 1 hari
            .filter(F.col("snapshot_date") == F.lit(snap_str).cast("date"))     # ──┘
        )
        customers_df = spark.read.parquet(f"s3a://{silver_bucket}/customers")   # Dimensi nasabah Silver

        gold_df = build_customer_engagement_metrics(
            events_df, snapshots_df, customers_df, snap_str, run_id
        ).cache()

        row_count = gold_df.count()
        if row_count <= 0:
            raise RuntimeError(f"DQ FAILED: gold.customer_engagement_metrics empty for {snap_str}.")

        target_path = f"s3a://{gold_bucket}/customer_engagement_metrics"
        (
            gold_df.write                                                       # ──┐
            .mode("overwrite")                                                  #   │ Dynamic partition
            .partitionBy("snapshot_date")                                       #   │ overwrite per tanggal
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | snapshot_date=%s | records=%d | duration=%.2fs | path=%s",
            run_id,
            snap_str,
            row_count,
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
