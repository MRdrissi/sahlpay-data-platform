"""ST-19-01: Contract of the streaming Silver layer.

The Silver streaming table extends the shared transaction contract
(US-09) with merchant enrichment, the amount band (US-11) and the
event date used for partitioning. Business validation and the
deduplication key are those of US-12.

This module only declares the contract: it contains no processing.
"""

from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
)

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.batch.us12_cleaning import DEDUPLICATION_KEY


SILVER_CLEAN_PATH = "s3a://lake/silver/transactions_clean/"

SILVER_CHECKPOINT_PATH = (
    "s3a://lake/checkpoints/silver_transactions_clean/"
)

PARTITION_COLUMNS = ("city", "event_date")

DEDUP_WATERMARK = "15 minutes"

# Re-exported so streaming code uses the same key as the batch Silver.
DEDUP_KEY = DEDUPLICATION_KEY

ENRICHMENT_FIELDS = (
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("amount_band", StringType(), True),
    StructField("event_date", DateType(), True),
)

SILVER_CLEAN_SCHEMA = StructType(
    list(TRANSACTION_SCHEMA.fields) + list(ENRICHMENT_FIELDS)
)
