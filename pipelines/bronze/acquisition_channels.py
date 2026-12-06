"""Bronze Layer Ingestion — `bronze.acquisition_channels` (CSV -> s3a://negarabank-bronze/acquisition_channels)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import DateType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="acquisition_channels",
    filename="acquisition_channels.csv",
    source_system="marketing_attribution",
    schema=StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("channel", StringType(), False),
            StructField("acquisition_date", DateType(), False),
            StructField("campaign_id", StringType(), True),
        ]
    ),
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
