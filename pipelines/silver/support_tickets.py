"""
Silver Layer Pipeline — Cleansed Support Tickets (`silver.support_tickets`).

Reads `s3a://<bronze>/support_tickets`, deduplicates on `ticket_id`, computes
`resolution_hours`, validates CSAT range (1-5), and writes Snappy Parquet to
`s3a://<silver>/support_tickets`.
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

logger = configure_logging("negarabank.silver_support_tickets")


def transform_support_tickets(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate tickets, standardize categories, and compute resolution hours."""
    dedup_win = (
        Window.partitionBy("ticket_id")                                         # ──┐ Deduplikasi ambil
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ record terbaru
    )

    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per PK
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("category", F.upper(F.trim(F.col("category"))))             #   │ Standardisasi kategori
        .withColumn("priority", F.upper(F.trim(F.col("priority"))))             #   │ Standardisasi prioritas
        .withColumn("channel", F.upper(F.trim(F.col("channel"))))               #   │ Standardisasi channel
        .withColumn("is_resolved", F.col("resolved_at").isNotNull())            #   │ Status selesai
        .withColumn(                                                            #   │ Durasi penyelesaian
            "resolution_hours",                                                 #   │ (jam) jika resolved
            F.when(                                                             #   │
                F.col("resolved_at").isNotNull(),                               #   │
                F.round(                                                        #   │
                    (F.unix_timestamp("resolved_at") - F.unix_timestamp("created_at")) / 3600.0,
                    2,                                                          #   │
                ),                                                              #   │
            ),                                                                  #   │
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "ticket_id",
        "customer_id",
        "created_at",
        "resolved_at",
        "is_resolved",
        "resolution_hours",
        "category",
        "priority",
        "satisfaction_score",
        "channel",
        "_run_id",
        "_processed_at",
    )


def validate_support_tickets(silver_df: DataFrame) -> dict:
    """Enforce Silver DQ gates: unique ticket_id and CSAT within 1-5 when present."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("ticket_id").alias("distinct_ids"),
        F.sum(
            F.when(
                F.col("satisfaction_score").isNotNull()
                & ((F.col("satisfaction_score") < 1) | (F.col("satisfaction_score") > 5)),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("invalid_csat"),
    ).collect()[0]

    if stats["total_rows"] <= 0:
        raise RuntimeError("DQ FAILED: silver.support_tickets is empty.")
    if stats["distinct_ids"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate ticket_id in silver.support_tickets.")
    if (stats["invalid_csat"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: {stats['invalid_csat']} rows with CSAT outside 1-5.")

    return {"records_processed": int(stats["total_rows"])}


def main() -> int:
    """Run Bronze -> Silver support_tickets pipeline."""
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    run_id = f"tkt-{uuid.uuid4().hex[:8]}"
    start_ts = time.perf_counter()

    spark = build_spark_session("negarabank-silver-support-tickets", dynamic_overwrite=False)
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/support_tickets")
        silver_df = transform_support_tickets(bronze_df, run_id).cache()        # Transform & hitung SLA
        dq = validate_support_tickets(silver_df)                                # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/support_tickets"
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
