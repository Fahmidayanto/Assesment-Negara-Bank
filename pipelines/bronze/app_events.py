"""Bronze Layer Ingestion — `bronze.app_events` (CSV -> s3a://negarabank-bronze/app_events)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import StringType, StructField, StructType, TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="app_events",
    filename="app_events.csv",
    source_system="kafka_clickstream",
    schema=StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("event_timestamp", TimestampType(), False),
            StructField("event_type", StringType(), False),
            StructField("screen_name", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("app_version", StringType(), True),
        ]
    ),
    partition_source_col="event_timestamp",
    partition_col="event_day",
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
