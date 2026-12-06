"""
Silver Layer Pipeline — Cleansed & OJK-Validated Credit Scores (`silver.credit_scores`).

Reads `s3a://<bronze>/credit_scores`, deduplicates on `score_id`, validates
score bounds (300-850) and probability_of_default (0.0000-1.0000), flags OJK
score-jump anomalies (> 100 points between consecutive assessments), and writes
Snappy Parquet to `s3a://<silver>/credit_scores`.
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

logger = configure_logging("negarabank.silver_credit_scores")


def transform_credit_scores(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate credit scores and flag OJK > 100-point jump anomalies."""
    dedup_win = (
        Window.partitionBy("score_id")                                          # ──┐ Deduplikasi ambil
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ record terbaru
    )
    history_win = (
        Window.partitionBy("customer_id")                                       # ──┐ Urutkan skor per
        .orderBy(F.col("score_date").asc(), F.col("score_id").asc())            # ──┘ nasabah kronologis
    )

    # Deduplikasi, cek lonjakan skor > 100 poin (aturan OJK), dan tambah audit cols
    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per PK
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("model_version", F.trim(F.col("model_version")))            #   │ Bersihkan spasi
        .withColumn("prev_credit_score", F.lag("credit_score").over(history_win))
        .withColumn(                                                            #   │ Flag anomali OJK:
            "dq_score_jump_anomaly",                                            #   │ lompatan > 100 poin
            F.when(                                                             #   │ antar asesmen
                F.col("prev_credit_score").isNotNull()                          #   │
                & (F.abs(F.col("credit_score") - F.col("prev_credit_score")) > 100),
                F.lit(True),                                                    #   │
            ).otherwise(F.lit(False)),                                          #   │
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "score_id",
        "customer_id",
        "score_date",
        "model_version",
        "credit_score",
        "probability_of_default",
        "features_used",
        "dq_score_jump_anomaly",
        "_run_id",
        "_processed_at",
    )


def validate_credit_scores(silver_df: DataFrame) -> dict:
    """Enforce Silver DQ gates: unique PK, score in 300-850, PD in 0.0-1.0."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("score_id").alias("distinct_ids"),
        F.sum(
            F.when(
                (F.col("credit_score") < 300) | (F.col("credit_score") > 850),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("invalid_scores"),
        F.sum(
            F.when(
                (F.col("probability_of_default") < 0)
                | (F.col("probability_of_default") > 1),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("invalid_pd"),
        F.sum(F.when(F.col("dq_score_jump_anomaly"), F.lit(1)).otherwise(F.lit(0))).alias(
            "score_jump_anomalies"
        ),
    ).collect()[0]

    if stats["total_rows"] <= 0:
        raise RuntimeError("DQ FAILED: silver.credit_scores is empty.")
    if stats["distinct_ids"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate score_id in silver.credit_scores.")
    if (stats["invalid_scores"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: {stats['invalid_scores']} scores outside 300-850.")
    if (stats["invalid_pd"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: {stats['invalid_pd']} PD values outside 0-1.")

    return {
        "records_processed": int(stats["total_rows"]),
        "score_jump_anomalies": int(stats["score_jump_anomalies"] or 0),
    }


def main() -> int:
    """Run Bronze -> Silver credit_scores pipeline."""
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    run_id = f"cscore-{uuid.uuid4().hex[:8]}"
    start_ts = time.perf_counter()

    spark = build_spark_session("negarabank-silver-credit-scores", dynamic_overwrite=False)
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/credit_scores")  # Baca Bronze scores
        silver_df = transform_credit_scores(bronze_df, run_id).cache()          # Transform & cek OJK
        dq = validate_credit_scores(silver_df)                                  # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/credit_scores"
        (
            silver_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Tulis Silver Parquet
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | records=%d | jump_anomalies=%d | duration=%.2fs | path=%s",
            run_id,
            dq["records_processed"],
            dq["score_jump_anomalies"],
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
