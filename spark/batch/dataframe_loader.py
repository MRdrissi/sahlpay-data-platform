"""US-09: Common DataFrame schemas and loading contracts.

Public loading interfaces:
    load_transactions(spark, path=BRONZE_PATH) -> DataFrame
    load_merchants(spark, path=MERCHANTS_PATH) -> DataFrame

Transactions use JSON Lines.
Merchants use a multiline JSON array.
Loaders preserve raw records without filtering or deduplication.
Event timestamps are interpreted using UTC.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
    TimestampType,
    DoubleType,
)


BRONZE_PATH = "s3a://lake/bronze/history/transactions_history.jsonl"
MERCHANTS_PATH = "s3a://lake/bronze/reference/merchants.json"

TIMEZONE = "UTC"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"


TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType(), True),
    StructField("type", StringType(), True),
    StructField("payer_wallet", StringType(), True),
    StructField("payee_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DecimalType(18, 2), True),
    StructField("event_time", TimestampType(), True),
])


MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])