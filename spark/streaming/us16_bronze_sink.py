"""US-16: JSON sink for raw transaction streams in Bronze."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)


BRONZE_RAW_PATH = "s3a://lake/bronze/transactions_raw/"


def start_bronze_sink(
        transactions_df: DataFrame,
        *,
        checkpoint_path: str,
        destination_path: str = BRONZE_RAW_PATH,
        available_now: bool = False,
) -> StreamingQuery:
    """Start a streaming JSON sink for raw transactions.

    Preserve all transaction records and contract fields.
    Do not apply business filtering, deduplication or watermarks.

    The destination and checkpoint paths can be overridden
    for isolated integration tests.
    """

    if not transactions_df.isStreaming:
        raise ValueError(
            "Bronze sink requires a streaming DataFrame."
        )

    # Preserve the ten fields of the transaction contract.
    bronze_df = transactions_df.select(
        *TRANSACTION_SCHEMA.fieldNames()
    )

    writer = (
        bronze_df.writeStream
        .format("json")
        .outputMode("append")
        .option("path", destination_path)
        .option("checkpointLocation", checkpoint_path)
        .option("ignoreNullFields", "false")
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .option("timeZone", TIMEZONE)
    )

    # Bounded execution for deterministic integration tests.
    if available_now:
        writer = writer.trigger(availableNow=True)

    return writer.start()
