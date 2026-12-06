"""Bronze Layer Ingestion — `bronze.credit_scores` (CSV -> s3a://negarabank-bronze/credit_scores)."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import BronzeTableSpec, run_bronze_ingestion  # noqa: E402

SPEC = BronzeTableSpec(
    table_name="credit_scores",
    filename="credit_scores.csv",
    source_system="databricks_ml_scoring",
    schema=StructType(
        [
            StructField("score_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("score_date", DateType(), False),
            StructField("model_version", StringType(), False),
            StructField("credit_score", IntegerType(), False),
            StructField("probability_of_default", DecimalType(5, 4), False),
            StructField("features_used", StringType(), True),
        ]
    ),
)

if __name__ == "__main__":
    sys.exit(run_bronze_ingestion(SPEC))
