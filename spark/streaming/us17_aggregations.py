"""US-17: transaction aggregations by city and status.

The same function works on a static DataFrame (tests, batch)
and on a streaming DataFrame (Kafka flow parsed by US-15).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


GROUP_COLUMNS = ("city", "status")
REQUIRED_COLUMNS = ("city", "status", "amount_mad")


def check_columns(transactions: DataFrame) -> None:
    """Fail early if the event contract columns are missing."""

    missing = [
        column
        for column in REQUIRED_COLUMNS
        if column not in transactions.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {', '.join(missing)}")


def aggregate_by_city_status(transactions: DataFrame) -> DataFrame:
    """Count events and compute total and average amounts.

    Same rules as US-10: all events are kept (duplicates
    included), totals stay decimal and averages are rounded
    to the cent (HALF_UP). No orderBy: sorting a streaming
    aggregation is only allowed in complete mode.
    """

    check_columns(transactions)

    return (
        transactions
        .groupBy(*GROUP_COLUMNS)
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount_mad").alias("total_mad"),
            F.round(
                F.avg(
                    F.col("amount_mad").cast("decimal(24,8)")
                ),
                2,
            ).alias("average_mad"),
        )
    )
