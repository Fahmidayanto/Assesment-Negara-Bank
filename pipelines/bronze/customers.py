"""Bronze Layer Ingestion — `bronze.customers` (CSV -> s3a://negarabank-bronze/customers)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="customers",
    filename="customers.csv",
    source_system="oracle_core_banking",
    schema=StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("full_name", StringType(), False),
            StructField("nik", StringType(), False),
            StructField("phone", StringType(), True),
            StructField("email", StringType(), True),
            StructField("city", StringType(), True),
            StructField("province", StringType(), True),
            StructField("registration_date", DateType(), False),
            StructField("kyc_status", StringType(), False),
            StructField("risk_score", DecimalType(5, 2), True),
            StructField("segment", StringType(), False),
        ]
    ),
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
