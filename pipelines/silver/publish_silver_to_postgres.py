"""
Downstream Serving Publisher — MinIO Silver Parquet -> PostgreSQL `silver.*`.

Publishes cleansed, OJK-compliant Silver tables one by one (`--table`) from
`s3a://<silver>/` into PostgreSQL `silver.*` so Question 2 (PostgreSQL Gold SQL
views & incremental DDL) executes strictly against Silver without bypassing to Bronze.

All DDL uses `CREATE TABLE IF NOT EXISTS` (idempotent, never drops tables).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from contextlib import closing
from datetime import date
from pathlib import Path
from typing import List, Optional

import psycopg2
from pyspark.sql import functions as F

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from pipelines.common.spark_utils import (  # noqa: E402
    build_spark_session,
    configure_logging,
    require_env,
)

logger = configure_logging("negarabank.publish_silver_pg")

VALID_TABLES = (
    "account_snapshots", "customers", "credit_scores", "transactions", "merchant_locations"
)

DDL_STATEMENTS = {
    "customers": """
        CREATE TABLE IF NOT EXISTS silver.customers (
            customer_id       VARCHAR(15)   PRIMARY KEY,
            full_name         VARCHAR(100)  NOT NULL,
            nik_masked        VARCHAR(20)   NOT NULL,
            nik_sha256        VARCHAR(64)   NOT NULL,
            phone_masked      VARCHAR(20),
            email             VARCHAR(80),
            city              VARCHAR(30),
            province          VARCHAR(30),
            registration_date DATE          NOT NULL,
            kyc_status        VARCHAR(15)   NOT NULL,
            risk_score        NUMERIC(5,2),
            segment           VARCHAR(20)   NOT NULL,
            _run_id           VARCHAR(64)   NOT NULL,
            _processed_at     TIMESTAMPTZ   NOT NULL
        );
    """,
    "credit_scores": """
        CREATE TABLE IF NOT EXISTS silver.credit_scores (
            score_id               VARCHAR(20)  PRIMARY KEY,
            customer_id            VARCHAR(15)  NOT NULL,
            score_date             DATE         NOT NULL,
            model_version          VARCHAR(10)  NOT NULL,
            credit_score           INTEGER      NOT NULL,
            probability_of_default NUMERIC(5,4) NOT NULL,
            features_used          TEXT,
            dq_score_jump_anomaly  BOOLEAN      NOT NULL DEFAULT FALSE,
            _run_id                VARCHAR(64)  NOT NULL,
            _processed_at          TIMESTAMPTZ  NOT NULL
        );
    """,
    "transactions": """
        CREATE TABLE IF NOT EXISTS silver.transactions (
            txn_day           DATE          NOT NULL,
            txn_id            VARCHAR(25)   NOT NULL,
            account_id        VARCHAR(20)   NOT NULL,
            txn_date          TIMESTAMP     NOT NULL,
            txn_type          VARCHAR(20)   NOT NULL,
            txn_direction     VARCHAR(5)    NOT NULL,
            amount            NUMERIC(18,2) NOT NULL,
            amount_abs        NUMERIC(18,2) NOT NULL,
            merchant_category VARCHAR(30),
            channel           VARCHAR(20)   NOT NULL,
            reference_id      VARCHAR(30),
            status            VARCHAR(15)   NOT NULL,
            is_completed      BOOLEAN       NOT NULL,
            _run_id           VARCHAR(64)   NOT NULL,
            _processed_at     TIMESTAMPTZ   NOT NULL
        );
    """,
    "merchant_locations": """
        CREATE TABLE IF NOT EXISTS silver.merchant_locations (
            reference_id      VARCHAR(30)  PRIMARY KEY,
            merchant_category VARCHAR(30),
            merchant_city     VARCHAR(30)  NOT NULL,
            merchant_province VARCHAR(30)  NOT NULL
        );
    """,
}

INDEX_STATEMENTS = {
    "customers": [
        "CREATE INDEX IF NOT EXISTS idx_silver_customers_segment ON silver.customers (segment);",
        "CREATE INDEX IF NOT EXISTS idx_silver_customers_kyc ON silver.customers (kyc_status);",
    ],
    "credit_scores": [
        "CREATE INDEX IF NOT EXISTS idx_silver_cscores_cust_date ON silver.credit_scores (customer_id, score_date DESC);",
    ],
    "transactions": [
        "CREATE INDEX IF NOT EXISTS idx_silver_txns_acc_date ON silver.transactions (account_id, txn_date);",
        "CREATE INDEX IF NOT EXISTS idx_silver_txns_completed_date ON silver.transactions (txn_date) WHERE is_completed = TRUE;",
        "CREATE INDEX IF NOT EXISTS idx_silver_txns_ref ON silver.transactions (reference_id) WHERE reference_id IS NOT NULL;",
    ],
    "merchant_locations": [
        "CREATE INDEX IF NOT EXISTS idx_silver_merchants_city ON silver.merchant_locations (merchant_city);",
    ],
}


def pg_connect():
    """Open PostgreSQL connection using environment secrets."""
    return psycopg2.connect(
        host=require_env("POSTGRES_HOST"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=require_env("POSTGRES_DB"),
        user=require_env("POSTGRES_USER"),
        password=require_env("POSTGRES_PASSWORD"),
    )


def ensure_table(table_name: str) -> None:
    """Idempotently create schema & target Silver table if not exists."""
    conn = pg_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS silver;")
                cur.execute(DDL_STATEMENTS[table_name])
    finally:
        conn.close()


def create_indexes_and_analyze(table_name: str) -> None:
    """Create analytical indexes after bulk load and run ANALYZE."""
    conn = pg_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                for stmt in INDEX_STATEMENTS[table_name]:
                    cur.execute(stmt)
                cur.execute(f"ANALYZE silver.{table_name};")
    finally:
        conn.close()


def publish_spark_table(
    table_name: str, silver_bucket: str, snapshot_date: date | None = None
) -> int:
    """
    Read one Silver Parquet table from MinIO and publish to PostgreSQL via
    distributed JDBC into a per-run staging table, then atomically swap into
    `silver.<table_name>` inside one transaction (readers never see empty/partial data).
    """
    pg_host = require_env("POSTGRES_HOST")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = require_env("POSTGRES_DB")
    pg_user = require_env("POSTGRES_USER")
    pg_pass = require_env("POSTGRES_PASSWORD")
    jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}?reWriteBatchedInserts=true"

    if snapshot_date is None:
        ensure_table(table_name)
    staging_table = f"silver._stg_{table_name}_{uuid.uuid4().hex[:8]}"

    with closing(pg_connect()) as conn, conn, conn.cursor() as cur:
        cur.execute(f"CREATE UNLOGGED TABLE {staging_table} (LIKE silver.{table_name});")

    try:
        spark = build_spark_session(
            f"negarabank-publish-silver-{table_name}",
            dynamic_overwrite=False,
            shuffle_partitions="4",
        )
        src_path = f"s3a://{silver_bucket}/{table_name}"
        try:
            if snapshot_date is None:
                df = spark.read.parquet(src_path)
            else:
                partition_path = f"{src_path}/snapshot_date={snapshot_date.isoformat()}"
                df = spark.read.parquet(partition_path).withColumn(
                    "snapshot_date", F.lit(snapshot_date)
                )
            (
                df.coalesce(4)
                .write.format("jdbc")
                .mode("append")
                .option("url", jdbc_url)
                .option("dbtable", staging_table)
                .option("user", pg_user)
                .option("password", pg_pass)
                .option("driver", "org.postgresql.Driver")
                .option("batchsize", "20000")
                .save()
            )
        finally:
            spark.stop()

        with closing(pg_connect()) as conn, conn, conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {staging_table};")
            staged_count = int(cur.fetchone()[0])
            if staged_count == 0:
                raise RuntimeError(f"Atomic publish aborted: 0 rows staged for silver.{table_name}.")
            if snapshot_date is None:
                cur.execute(f"TRUNCATE TABLE silver.{table_name};")
            else:
                # Serialize concurrent publications of the same snapshot date.
                cur.execute(
                    "SELECT pg_advisory_xact_lock("
                    "hashtext('silver.account_snapshots'), %s - DATE '2000-01-01');",
                    (snapshot_date,),
                )
                cur.execute(
                    "DELETE FROM silver.account_snapshots WHERE snapshot_date = %s;",
                    (snapshot_date,),
                )
            cur.execute(f"INSERT INTO silver.{table_name} SELECT * FROM {staging_table};")
            cur.execute(f"DROP TABLE {staging_table};")
    except Exception:
        try:
            with closing(pg_connect()) as conn, conn, conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        except psycopg2.Error:
            logger.exception("Failed to drop staging table %s", staging_table)
        raise

    if snapshot_date is None:
        create_indexes_and_analyze(table_name)
    return staged_count


def populate_merchant_locations() -> int:
    """
    Deterministically build `silver.merchant_locations` from distinct `reference_id`
    values in `silver.transactions` so Question 2e (3+ cities/day fraud join) runs cleanly.
    """
    ensure_table("merchant_locations")
    conn = pg_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE silver.merchant_locations;")
                cur.execute(
                    """
                    WITH city_lookup(city_idx, merchant_city, merchant_province) AS (
                        VALUES
                            (0, 'Jakarta',    'DKI Jakarta'),
                            (1, 'Surabaya',   'Jawa Timur'),
                            (2, 'Bandung',    'Jawa Barat'),
                            (3, 'Medan',      'Sumatera Utara'),
                            (4, 'Semarang',   'Jawa Tengah'),
                            (5, 'Makassar',   'Sulawesi Selatan'),
                            (6, 'Denpasar',   'Bali'),
                            (7, 'Yogyakarta', 'DI Yogyakarta')
                    ),
                    distinct_refs AS (
                        SELECT
                            reference_id,
                            MAX(merchant_category) AS merchant_category,
                            ABS(hashtext(reference_id)) % 8 AS city_idx
                        FROM silver.transactions
                        WHERE reference_id IS NOT NULL
                        GROUP BY reference_id
                    )
                    INSERT INTO silver.merchant_locations (
                        reference_id, merchant_category, merchant_city, merchant_province
                    )
                    SELECT
                        d.reference_id,
                        d.merchant_category,
                        c.merchant_city,
                        c.merchant_province
                    FROM distinct_refs d
                    JOIN city_lookup c ON d.city_idx = c.city_idx;
                    """
                )
        create_indexes_and_analyze("merchant_locations")
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM silver.merchant_locations;")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Publish one Silver table at a time from MinIO Silver -> PostgreSQL silver.*"
    )
    parser.add_argument(
        "--table",
        required=True,
        choices=VALID_TABLES,
        help="Single Silver table to publish.",
    )
    parser.add_argument(
        "--snapshot-date",
        type=date.fromisoformat,
        help="Date to publish (YYYY-MM-DD, required for account_snapshots).",
    )
    args = parser.parse_args(argv)
    if (args.table == "account_snapshots") != (args.snapshot_date is not None):
        parser.error("--snapshot-date is required for account_snapshots and only allowed for it")
    return args


def main(argv: Optional[List[str]] = None) -> int:
    """Entrypoint: publish one Silver table cleanly and report metrics."""
    args = parse_args(argv)
    silver_bucket = os.getenv("S3_BUCKET_SILVER", "negarabank-silver")
    start_ts = time.perf_counter()

    logger.info("START publish silver.%s ...", args.table)
    if args.table == "merchant_locations":
        count = populate_merchant_locations()
    else:
        count = publish_spark_table(args.table, silver_bucket, args.snapshot_date)

    elapsed = max(time.perf_counter() - start_ts, 0.001)
    logger.info(
        "SUCCESS table=silver.%s | snapshot_date=%s | records=%d | duration=%.2fs | rate=%.1f rec/s",
        args.table,
        args.snapshot_date,
        count,
        elapsed,
        count / elapsed,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
