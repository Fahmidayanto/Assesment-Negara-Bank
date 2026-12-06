"""
Silver Layer Pipeline — Cleansed Acquisition Channels (`silver.acquisition_channels`).

Reads `s3a://<bronze>/acquisition_channels`, deduplicates on `customer_id`,
standardizes channel & campaign_id (defaulting NULL campaign_id to 'DIRECT'),
runs DQ assertions, and writes Snappy Parquet to `s3a://<silver>/acquisition_channels`.
"""

from __future__ import annotations

import os
import sys
import time
import uuid
from pathlib import Path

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

logger = configure_logging("negarabank.silver_acquisition_channels")


def transform_acquisition_channels(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate acquisition records and standardize channel/campaign fields."""
    dedup_win = (
        Window.partitionBy("customer_id")                                       # ──┐ Deduplikasi ambil
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ record terbaru
    )

    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per PK
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("channel", F.upper(F.trim(F.col("channel"))))               #   │ Standardisasi channel
        .withColumn(                                                            #   │ Isi NULL campaign_id
            "campaign_id",                                                      #   │ menjadi 'DIRECT'
            F.coalesce(F.nullif(F.trim(F.col("campaign_id")), F.lit("")), F.lit("DIRECT")),
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "customer_id",
        "channel",
        "acquisition_date",
        "campaign_id",
        "_run_id",
        "_processed_at",
    )


def validate_acquisition_channels(silver_df: DataFrame) -> dict:
    """Enforce Silver DQ gates: non-empty and unique customer_id."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("customer_id").alias("distinct_ids"),
    ).collect()[0]

    if stats["total_rows"] <= 0:
        raise RuntimeError("DQ FAILED: silver.acquisition_channels is empty.")
    if stats["distinct_ids"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate customer_id in silver.acquisition_channels.")

    return {"records_processed": int(stats["total_rows"])}


def main() -> int:
    """Run Bronze -> Silver acquisition_channels pipeline."""
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    run_id = f"acq-{uuid.uuid4().hex[:8]}"
    start_ts = time.perf_counter()

    spark = build_spark_session(
        "negarabank-silver-acquisition-channels", dynamic_overwrite=False
    )
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/acquisition_channels")
        silver_df = transform_acquisition_channels(bronze_df, run_id).cache()   # Transform & normalisasi
        dq = validate_acquisition_channels(silver_df)                           # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/acquisition_channels"
        (
            silver_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Tulis Silver Parquet
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | records=%d | duration=%.2fs | path=%s",
            run_id,
            dq["records_processed"],
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
