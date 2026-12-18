"""US-17: display city/status aggregations in complete mode."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from spark.streaming.us17_aggregations import aggregate_by_city_status


OUTPUT_MODE = "complete"
PROCESSING_TIME = "5 seconds"
# 10 cities x 5 statuses = 50 rows at most.
NUM_ROWS = 50


def build_city_status_view(transactions: DataFrame) -> DataFrame:
    """Aggregate by city and status, sorted for readability.

    Sorting a streaming aggregation is only allowed in
    complete mode, which this view is designed for.
    """

    return (
        aggregate_by_city_status(transactions)
        .orderBy("city", "status")
    )


def start_city_status_console(
        transactions: DataFrame,
        *,
        processing_time: str = PROCESSING_TIME,
        num_rows: int = NUM_ROWS,
        truncate: bool = False,
) -> StreamingQuery:
    """Print the full aggregation table at each micro-batch."""

    if not transactions.isStreaming:
        raise ValueError(
            "City/status console requires a streaming DataFrame."
        )

    return (
        build_city_status_view(transactions)
        .writeStream
        .format("console")
        .outputMode(OUTPUT_MODE)
        .option("numRows", num_rows)
        .option("truncate", truncate)
        .trigger(processingTime=processing_time)
        .start()
    )
