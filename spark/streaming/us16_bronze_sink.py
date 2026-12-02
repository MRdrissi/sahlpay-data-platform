"""US-16: JSON sink for raw transaction streams in Bronze."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)


BRONZE_RAW_PATH = "s3a://lake/bronze/transactions_raw/"

BRONZE_CHECKPOINT_PATH = (
    "s3a://lake/checkpoints/bronze_transactions/"
)


def start_bronze_sink(
        transactions_df: DataFrame,
        *,
        checkpoint_path: str = BRONZE_CHECKPOINT_PATH,
        destination_path: str = BRONZE_RAW_PATH,
        available_now: bool = False,
) -> StreamingQuery:
    """Start a streaming JSON sink for raw transactions.

    Preserve all transaction records and contract fields.
    Do not apply business filtering, deduplication or watermarks.

    Use a persistent and dedicated checkpoint by default.
    Tests must provide isolated destination and checkpoint paths.
    """

    if not transactions_df.isStreaming:
        raise ValueError(
            "Bronze sink requires a streaming DataFrame."
        )

    if (
            destination_path != BRONZE_RAW_PATH
            and checkpoint_path == BRONZE_CHECKPOINT_PATH
    ):
        raise ValueError(
            "A custom destination requires an isolated "
            "checkpoint path."
        )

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

    if available_now:
        writer = writer.trigger(availableNow=True)

    return writer.start()
