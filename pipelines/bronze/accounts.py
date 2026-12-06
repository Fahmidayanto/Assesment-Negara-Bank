"""Bronze Layer Ingestion — `bronze.accounts` (CSV -> s3a://negarabank-bronze/accounts)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="accounts",
    filename="accounts.csv",
    source_system="oracle_core_banking",
    schema=StructType(
        [
            StructField("account_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("account_type", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("opened_date", DateType(), False),
            StructField("status", StringType(), False),
            StructField("balance", DecimalType(18, 2), False),
            StructField("credit_limit", DecimalType(18, 2), True),
            StructField("interest_rate", DecimalType(5, 4), True),
        ]
    ),
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
