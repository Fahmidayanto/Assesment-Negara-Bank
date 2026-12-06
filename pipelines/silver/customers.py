"""
Silver Layer Pipeline — Cleansed & OJK PII-Masked Customers (`silver.customers`).

Reads raw `s3a://<bronze>/customers`, deduplicates on `customer_id`, applies
mandatory OJK PII masking (`nik` 16-digit mask + SHA-256 hash, `phone` last-4-digits),
runs Data Quality assertions, and writes Snappy Parquet to `s3a://<silver>/customers`.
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

logger = configure_logging("negarabank.silver_customers")


def transform_customers(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate customers, standardize text fields, and mask PII per OJK rules."""
    dedup_win = (
        Window.partitionBy("customer_id")                                       # ──┐ Deduplikasi ambil
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ record terbaru
    )

    # Bersihkan string, terapkan OJK PII masking (NIK & phone), dan tambah audit cols
    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per PK
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("kyc_status", F.upper(F.trim(F.col("kyc_status"))))         #   │ Standardisasi KYC
        .withColumn("segment", F.upper(F.trim(F.col("segment"))))               #   │ Standardisasi segmen
        .withColumn("nik_sha256", F.sha2(F.col("nik"), 256))                    #   │ Hash NIK utk dedup
        .withColumn(                                                            #   │ Masking NIK 16 digit
            "nik_masked",                                                       #   │ (tampil 4 digit akhir)
            F.concat(F.lit("************"), F.substring(F.col("nik"), -4, 4)),  #   │
        )                                                                       #   │
        .withColumn(                                                            #   │ Masking nomor HP
            "phone_masked",                                                     #   │ (tampil 4 digit akhir)
            F.when(                                                             #   │
                F.col("phone").isNotNull() & (F.length(F.col("phone")) >= 4),   #   │
                F.concat(F.lit("*******"), F.substring(F.col("phone"), -4, 4)), #   │
            ),                                                                  #   │
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "customer_id",
        "full_name",
        "nik_masked",
        "nik_sha256",
        "phone_masked",
        "email",
        "city",
        "province",
        "registration_date",
        "kyc_status",
        "risk_score",
        "segment",
        "_run_id",
        "_processed_at",
    )


def validate_customers(silver_df: DataFrame) -> dict:
    """Enforce Silver DQ gates: non-empty, unique PK, zero NULL customer_id, duplicate NIK count."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("customer_id").alias("distinct_ids"),
        F.countDistinct("nik_sha256").alias("distinct_niks"),
        F.sum(F.when(F.col("customer_id").isNull(), F.lit(1)).otherwise(F.lit(0))).alias(
            "null_pks"
        ),
    ).collect()[0]

    if stats["total_rows"] <= 0:
        raise RuntimeError("DQ FAILED: silver.customers is empty.")
    if stats["distinct_ids"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate customer_id in silver.customers.")
    if (stats["null_pks"] or 0) > 0:
        raise RuntimeError("DQ FAILED: NULL customer_id found.")

    return {
        "records_processed": int(stats["total_rows"]),
        "distinct_niks": int(stats["distinct_niks"]),
        "duplicate_nik_rows": int(stats["total_rows"] - stats["distinct_niks"]),
    }


def main() -> int:
    """Run Bronze -> Silver customers pipeline."""
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    run_id = f"cust-{uuid.uuid4().hex[:8]}"
    start_ts = time.perf_counter()

    spark = build_spark_session("negarabank-silver-customers", dynamic_overwrite=False)
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/customers")      # Baca Bronze customers
        silver_df = transform_customers(bronze_df, run_id).cache()              # Transform & mask PII
        dq = validate_customers(silver_df)                                      # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/customers"
        (
            silver_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Tulis Silver Parquet
            .option("compression", "snappy")                                    #   │ (PII sudah dimask)
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | records=%d | dup_nik=%d | duration=%.2fs | path=%s",
            run_id,
            dq["records_processed"],
            dq["duplicate_nik_rows"],
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
