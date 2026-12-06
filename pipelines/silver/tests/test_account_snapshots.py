"""
Unit & Integration Tests for Soal 1b Daily Account Snapshot Pipeline.

Verifies:
1. Only COMPLETED transactions are aggregated (FAILED/REVERSED excluded)
2. Zero fan-out on account balances & exact balance reconciliation
3. OJK KYC compliance flagging (ACTIVE+PENDING and REJECTED+txn flagged False)
4. DataQualityError raised on duplicate account_id
5. Idempotency: re-running same snapshot_date yields identical rows & sums
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Ensure pipeline module is importable when running pytest from workspace root
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from account_snapshots import (  # noqa: E402
    DataQualityError,
    build_daily_account_snapshot,
    run_data_quality_assertions,
)
from publish_silver_to_postgres import parse_args as parse_publish_args  # noqa: E402


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    """Lightweight local SparkSession for unit tests."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test-daily-account-snapshot")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _sample_dataframes(spark: SparkSession):
    accounts_schema = StructType(
        [
            StructField("account_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("account_type", StringType(), False),
            StructField("status", StringType(), False),
            StructField("balance", DecimalType(18, 2), False),
            StructField("credit_limit", DecimalType(18, 2), True),
        ]
    )
    txns_schema = StructType(
        [
            StructField("txn_id", StringType(), False),
            StructField("account_id", StringType(), False),
            StructField("txn_date", TimestampType(), False),
            StructField("txn_type", StringType(), False),
            StructField("amount", DecimalType(18, 2), False),
            StructField("status", StringType(), False),
        ]
    )
    customers_schema = StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("kyc_status", StringType(), False),
        ]
    )

    accounts_df = spark.createDataFrame(
        [
            ("ACC1", "CUST1", "SAVINGS", "ACTIVE", Decimal("1000000.00"), None),
            ("ACC2", "CUST2", "CREDIT_CARD", "ACTIVE", Decimal("500000.00"), Decimal("5000000.00")),
            ("ACC3", "CUST3", "SAVINGS", "DORMANT", Decimal("250000.00"), None),
        ],
        schema=accounts_schema,
    )
    txns_df = spark.createDataFrame(
        [
            ("TXN1", "ACC1", datetime(2026, 1, 31, 10, 0), "CREDIT", Decimal("200000.00"), "COMPLETED"),
            ("TXN2", "ACC1", datetime(2026, 1, 31, 11, 0), "DEBIT", Decimal("50000.00"), "COMPLETED"),
            ("TXN3", "ACC1", datetime(2026, 1, 31, 12, 0), "PAYMENT", Decimal("999999.00"), "FAILED"),
            ("TXN4", "ACC1", datetime(2026, 1, 31, 13, 0), "PAYMENT", Decimal("888888.00"), "REVERSED"),
            ("TXN5", "ACC3", datetime(2026, 1, 31, 14, 0), "DEBIT", Decimal("10000.00"), "COMPLETED"),
        ],
        schema=txns_schema,
    )
    customers_df = spark.createDataFrame(
        [
            ("CUST1", "VERIFIED"),
            ("CUST2", "PENDING"),   # ACTIVE + PENDING -> OJK non-compliant
            ("CUST3", "REJECTED"),  # REJECTED + txn > 0 -> OJK non-compliant
        ],
        schema=customers_schema,
    )
    return accounts_df, txns_df, customers_df


def test_completed_filter_and_ojk_compliance(spark: SparkSession) -> None:
    """Verify COMPLETED-only aggregation, balance integrity, and OJK flags."""
    accounts_df, txns_df, customers_df = _sample_dataframes(spark)
    snap_dt = date(2026, 1, 31)

    snapshot_df = build_daily_account_snapshot(
        accounts_df, txns_df, customers_df, snap_dt, run_id="test-run-1"
    )
    dq = run_data_quality_assertions(accounts_df, snapshot_df)

    assert dq["records_processed"] == 3
    assert dq["total_balance"] == "1750000.00"
    assert dq["total_daily_txns"] == 3
    assert dq["ojk_flagged_accounts"] == 2

    rows = {r["account_id"]: r for r in snapshot_df.collect()}
    assert rows["ACC1"]["daily_txn_count"] == 2
    assert rows["ACC1"]["daily_txn_amount"] == Decimal("250000.00")
    assert rows["ACC1"]["daily_credit_amount"] == Decimal("200000.00")
    assert rows["ACC1"]["daily_debit_amount"] == Decimal("50000.00")
    assert rows["ACC1"]["dq_ojk_compliant"] is True
    assert rows["ACC2"]["dq_ojk_compliant"] is False
    assert rows["ACC3"]["dq_ojk_compliant"] is False


def test_dq_fails_on_duplicate_account(spark: SparkSession) -> None:
    """Verify DQ gate blocks publication when duplicate account_id appears."""
    accounts_df, txns_df, customers_df = _sample_dataframes(spark)
    snap_dt = date(2026, 1, 31)

    snapshot_df = build_daily_account_snapshot(
        accounts_df, txns_df, customers_df, snap_dt, run_id="test-run-dup"
    )
    corrupted_df = snapshot_df.union(snapshot_df.limit(1))

    with pytest.raises(DataQualityError):
        run_data_quality_assertions(accounts_df, corrupted_df)


def test_idempotent_partition_overwrite(spark: SparkSession, tmp_path: Path) -> None:
    """Verify re-running same snapshot_date produces identical output without touching other dates."""
    accounts_df, txns_df, customers_df = _sample_dataframes(spark)
    out_dir = str(tmp_path / "silver_snapshots")

    # Write Day 1 and Day 2
    for d, rid in ((date(2026, 1, 30), "run-d1"), (date(2026, 1, 31), "run-d2-a")):
        df = build_daily_account_snapshot(accounts_df, txns_df, customers_df, d, run_id=rid)
        df.write.mode("overwrite").partitionBy("snapshot_date").parquet(out_dir)

    # Re-run Day 2 (idempotency check)
    df_rerun = build_daily_account_snapshot(
        accounts_df, txns_df, customers_df, date(2026, 1, 31), run_id="run-d2-b"
    )
    df_rerun.write.mode("overwrite").partitionBy("snapshot_date").parquet(out_dir)

    result_df = spark.read.parquet(out_dir)
    assert result_df.count() == 6  # 3 rows Day 1 + 3 rows Day 2 (no duplicates, Day 1 intact)
    day2_runs = {
        r["_run_id"]
        for r in result_df.filter(result_df.snapshot_date == date(2026, 1, 31)).collect()
    }
    assert day2_runs == {"run-d2-b"}


def test_snapshot_publish_requires_an_explicit_partition() -> None:
    args = parse_publish_args(["--table", "account_snapshots", "--snapshot-date", "2026-01-31"])
    assert args.snapshot_date == date(2026, 1, 31)

    with pytest.raises(SystemExit) as exc:
        parse_publish_args(["--table", "account_snapshots"])
    assert exc.value.code == 2
