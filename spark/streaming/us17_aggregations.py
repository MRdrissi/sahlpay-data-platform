"""US-17: transaction aggregations by city and status.

The same functions work on a static DataFrame (tests, batch)
and on a streaming DataFrame (Kafka flow parsed by US-15).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


GROUP_COLUMNS = ("city", "status")
REQUIRED_COLUMNS = ("city", "status", "amount_mad")

# ST-17-03: late events are accepted up to 10 minutes,
# aggregated in 5-minute tumbling windows of event_time.
EVENT_TIME_COLUMN = "event_time"
WATERMARK_DELAY = "10 minutes"
WINDOW_DURATION = "5 minutes"


def check_columns(
        transactions: DataFrame,
        required: tuple = REQUIRED_COLUMNS,
) -> None:
    """Fail early if the event contract columns are missing."""

    missing = [
        column
        for column in required
        if column not in transactions.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {', '.join(missing)}")


def amount_metrics() -> list:
    """Same rules as US-10: all events counted, decimal totals,
    averages rounded to the cent (HALF_UP)."""

    return [
        F.count("*").alias("event_count"),
        F.sum("amount_mad").alias("total_mad"),
        F.round(
            F.avg(F.col("amount_mad").cast("decimal(24,8)")),
            2,
        ).alias("average_mad"),
    ]


def aggregate_by_city_status(transactions: DataFrame) -> DataFrame:
    """Count events and compute total and average amounts.

    No orderBy: sorting a streaming aggregation is only
    allowed in complete mode.
    """

    check_columns(transactions)

    return (
        transactions
        .groupBy(*GROUP_COLUMNS)
        .agg(*amount_metrics())
    )


def aggregate_with_watermark(
        transactions: DataFrame,
        watermark_delay: str = WATERMARK_DELAY,
        window_duration: str = WINDOW_DURATION,
) -> DataFrame:
    """Aggregate by event-time window, city and status.

    The watermark tells Spark how late an event may arrive:
    once it passes the end of a window, the window is final,
    its state is dropped and later events for it are ignored.
    This also makes the append output mode possible.
    """

    check_columns(transactions, REQUIRED_COLUMNS + (EVENT_TIME_COLUMN,))

    return (
        transactions
        .withWatermark(EVENT_TIME_COLUMN, watermark_delay)
        .groupBy(
            F.window(EVENT_TIME_COLUMN, window_duration).alias("window"),
            *GROUP_COLUMNS,
        )
        .agg(*amount_metrics())
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            *GROUP_COLUMNS,
            "event_count",
            "total_mad",
            "average_mad",
        )
    )
