"""Bronze Layer Ingestion — `bronze.transactions` (CSV -> s3a://negarabank-bronze/transactions)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="transactions",
    filename="transactions.csv",
    source_system="oracle_core_banking",
    schema=StructType(
        [
            StructField("txn_id", StringType(), False),
            StructField("account_id", StringType(), False),
            StructField("txn_date", TimestampType(), False),
            StructField("txn_type", StringType(), False),
            StructField("amount", DecimalType(18, 2), False),
            StructField("merchant_category", StringType(), True),
            StructField("channel", StringType(), False),
            StructField("reference_id", StringType(), True),
            StructField("status", StringType(), False),
        ]
    ),
    partition_source_col="txn_date",
    partition_col="txn_day",
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
