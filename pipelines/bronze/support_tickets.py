"""Bronze Layer Ingestion — `bronze.support_tickets` (CSV -> s3a://negarabank-bronze/support_tickets)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="support_tickets",
    filename="support_tickets.csv",
    source_system="zendesk_support",
    schema=StructType(
        [
            StructField("ticket_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("created_at", TimestampType(), False),
            StructField("resolved_at", TimestampType(), True),
            StructField("category", StringType(), False),
            StructField("priority", StringType(), False),
            StructField("satisfaction_score", DecimalType(3, 1), True),
            StructField("channel", StringType(), False),
        ]
    ),
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
