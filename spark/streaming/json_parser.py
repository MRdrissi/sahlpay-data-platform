"""US-15: Parse Kafka JSON messages into typed transactions."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)


def parse_transactions(kafka_df: DataFrame) -> DataFrame:
    """Parse Kafka values using the shared transaction schema.

    Reject malformed JSON using FAILFAST.
    Preserve duplicates, late events and nullable fields.
    Return only the ten transaction fields.
    """

    return (
        kafka_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                TRANSACTION_SCHEMA,
                options={
                    "mode": "FAILFAST",
                    "timestampFormat": TIMESTAMP_FORMAT,
                    "timeZone": TIMEZONE,
                },
            ).alias("transaction")
        )
        .select("transaction.*")
    )