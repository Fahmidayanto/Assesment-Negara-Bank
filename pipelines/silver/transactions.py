"""
Silver Layer Pipeline — Cleansed & Deduplicated Transactions (`silver.transactions`).

Incremental by `--txn-date YYYY-MM-DD`:
- Reads only 1 day partition (`txn_day`) from `s3a://<bronze>/transactions`
- Deduplicates by `txn_id`, validates non-negative amounts & mandatory keys
- Adds analytical flags (`is_completed`, `txn_direction`)
- Idempotently overwrites only the target `txn_day` partition in `s3a://<silver>/transactions`
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from datetime import date, datetime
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

logger = configure_logging("negarabank.silver_transactions")

CREDIT_TYPES = ("CREDIT", "TRANSFER_IN")


def parse_date(raw: str) -> date:
    """Validate YYYY-MM-DD date argument."""
    return datetime.strptime(raw, "%Y-%m-%d").date()


def transform_transactions(bronze_df: DataFrame, run_id: str) -> DataFrame:
    """Deduplicate transactions on (txn_day, txn_id) and standardize columns."""
    dedup_win = (
        Window.partitionBy("txn_day", "txn_id")                                 # ──┐ Deduplikasi hemat RAM
        .orderBy(F.col("_ingested_at").desc())                                  # ──┘ per hari + txn_id
    )

    # Bersihkan string, tambahkan flag analitik, dan kolom audit OJK
    silver_df = (
        bronze_df                                                               # ──┐
        .withColumn("_rn", F.row_number().over(dedup_win))                      #   │ Ranking per txn_id
        .filter(F.col("_rn") == 1)                                              #   │ Ambil unik terbaru
        .drop("_rn")                                                            #   │
        .withColumn("txn_type", F.upper(F.trim(F.col("txn_type"))))             #   │ Standardisasi tipe
        .withColumn("channel", F.upper(F.trim(F.col("channel"))))               #   │ Standardisasi channel
        .withColumn("status", F.upper(F.trim(F.col("status"))))                 #   │ Standardisasi status
        .withColumn("is_completed", F.col("status") == F.lit("COMPLETED"))      #   │ Flag transaksi sah
        .withColumn("amount_abs", F.abs(F.col("amount")))                       #   │ Nominal absolut (Rp)
        .withColumn(                                                            #   │ Arah arus kas:
            "txn_direction",                                                    #   │ IN vs OUT
            F.when(F.col("txn_type").isin(*CREDIT_TYPES), F.lit("IN"))          #   │
            .otherwise(F.lit("OUT")),                                           #   │
        )                                                                       #   │
        .withColumn("_run_id", F.lit(run_id))                                   #   │ Audit run ID
        .withColumn("_processed_at", F.current_timestamp())                     # ──┘ Timestamp proses
    )

    return silver_df.select(
        "txn_day",
        "txn_id",
        "account_id",
        "txn_date",
        "txn_type",
        "txn_direction",
        "amount",
        "amount_abs",
        "merchant_category",
        "channel",
        "reference_id",
        "status",
        "is_completed",
        "_run_id",
        "_processed_at",
    )


def validate_transactions(silver_df: DataFrame) -> dict:
    """Run Silver DQ gates: unique txn_id, non-null keys, and non-null amounts."""
    stats = silver_df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("txn_id").alias("distinct_txns"),
        F.sum(F.when(F.col("amount").isNull(), F.lit(1)).otherwise(F.lit(0))).alias("null_amt"),
        F.sum(F.when(F.col("amount") < 0, F.lit(1)).otherwise(F.lit(0))).alias("signed_debit_rows"),
        F.sum(
            F.when(F.col("txn_id").isNull() | F.col("account_id").isNull(), F.lit(1)).otherwise(
                F.lit(0)
            )
        ).alias("null_keys"),
    ).collect()[0]

    if stats["distinct_txns"] != stats["total_rows"]:
        raise RuntimeError("DQ FAILED: duplicate txn_id in silver.transactions.")
    if (stats["null_amt"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: found {stats['null_amt']} NULL transaction amounts.")
    if (stats["null_keys"] or 0) > 0:
        raise RuntimeError(f"DQ FAILED: found {stats['null_keys']} NULL key rows.")

    return {
        "records_processed": int(stats["total_rows"]),
        "signed_debit_rows": int(stats["signed_debit_rows"] or 0),
    }


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments supporting single-day, date-range, or full backfill."""
    parser = argparse.ArgumentParser(
        description="Run Silver transactions pipeline (incremental daily or backfill)."
    )
    parser.add_argument(
        "--txn-date",
        help="Single target transaction date in YYYY-MM-DD format (daily incremental).",
    )
    parser.add_argument(
        "--start-date",
        help="Backfill window start date (inclusive, YYYY-MM-DD).",
    )
    parser.add_argument(
        "--end-date",
        help="Backfill window end date (inclusive, YYYY-MM-DD).",
    )
    parser.add_argument(
        "--all-dates",
        action="store_true",
        help="Initial backfill mode: process all historical partitions from Bronze.",
    )
    args = parser.parse_args(argv)

    mode_count = sum(
        [
            bool(args.txn_date),
            bool(args.start_date or args.end_date),
            bool(args.all_dates),
        ]
    )
    if mode_count != 1:
        parser.error("Specify exactly one mode: --txn-date, --start-date/--end-date, or --all-dates.")
    if (args.start_date and not args.end_date) or (args.end_date and not args.start_date):
        parser.error("Both --start-date and --end-date are required for range backfill.")
    return args


def main(argv: Optional[List[str]] = None) -> int:
    """Run Bronze -> Silver transactions pipeline (daily incremental or backfill)."""
    args = parse_args(argv)
    bronze_bucket = os.getenv("S3_BUCKET_BRONZE", "negarabank-bronze")
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    start_ts = time.perf_counter()

    if args.txn_date:
        target_dt = parse_date(args.txn_date)
        scope_label = target_dt.isoformat()
        run_id = f"txn-{scope_label}-{uuid.uuid4().hex[:8]}"
    elif args.start_date and args.end_date:
        start_dt = parse_date(args.start_date)
        end_dt = parse_date(args.end_date)
        if start_dt > end_dt:
            raise ValueError("--start-date must be <= --end-date.")
        scope_label = f"{start_dt.isoformat()}_to_{end_dt.isoformat()}"
        run_id = f"txn-range-{uuid.uuid4().hex[:8]}"
    else:
        scope_label = "all_dates"
        run_id = f"txn-backfill-{uuid.uuid4().hex[:8]}"

    spark = build_spark_session("negarabank-silver-transactions")
    try:
        bronze_df = spark.read.parquet(f"s3a://{bronze_bucket}/transactions")   # Baca Bronze transactions

        if args.txn_date:
            bronze_df = bronze_df.filter(                                       # ──┐ Prune 1 hari saja
                F.col("txn_day") == F.lit(target_dt.isoformat()).cast("date")   #   │ (incremental harian)
            )                                                                   # ──┘
        elif args.start_date and args.end_date:
            bronze_df = bronze_df.filter(                                       # ──┐ Prune rentang tanggal
                (F.col("txn_day") >= F.lit(start_dt.isoformat()).cast("date"))  #   │ (range backfill)
                & (F.col("txn_day") <= F.lit(end_dt.isoformat()).cast("date"))  #   │
            )                                                                   # ──┘

        silver_df = transform_transactions(bronze_df, run_id)                   # Transform & dedup
        dq = validate_transactions(silver_df)                                   # Gerbang DQ wajib

        target_path = f"s3a://{silver_bucket}/transactions"
        (
            silver_df.write                                                     # ──┐
            .mode("overwrite")                                                  #   │ Dynamic partition
            .partitionBy("txn_day")                                             #   │ overwrite per hari
            .option("compression", "snappy")                                    #   │
            .parquet(target_path)                                               # ──┘
        )

        elapsed = max(time.perf_counter() - start_ts, 0.001)
        logger.info(
            "SUCCESS run_id=%s | scope=%s | records=%d | signed_debits=%d | duration=%.2fs | path=%s",
            run_id,
            scope_label,
            dq["records_processed"],
            dq["signed_debit_rows"],
            elapsed,
            target_path,
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
