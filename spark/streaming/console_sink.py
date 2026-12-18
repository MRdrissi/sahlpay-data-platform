"""Reusable console sink for transaction streams."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


def start_console_sink(
        transactions_df: DataFrame,
        *,
        processing_time: str = "5 seconds",
        num_rows: int = 20,
        truncate: bool = False,
) -> StreamingQuery:
    """Display new transactions at each micro-batch.

    This sink is intended for debugging and validation.
    It does not persist transactions.
    """

    if not transactions_df.isStreaming:
        raise ValueError(
            "Console sink requires a streaming DataFrame."
        )

    return (
        transactions_df.writeStream
        .format("console")
        .outputMode("append")
        .option("numRows", num_rows)
        .option("truncate", truncate)
        .trigger(processingTime=processing_time)
        .start()
    )
