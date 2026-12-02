"""US-10: Business analytics using the Spark DataFrame API."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filter_transactions(
        transactions: DataFrame,
        transaction_type: str | None = None,
        status: str | None = None,
        city: str | None = None,
) -> DataFrame:
    """Keep events matching all provided criteria."""

    if transaction_type is not None:
        transactions = transactions.filter(
            F.col("type") == transaction_type
        )

    if status is not None:
        transactions = transactions.filter(
            F.col("status") == status
        )

    if city is not None:
        transactions = transactions.filter(
            F.lower(F.col("city")) == city.lower()
        )

    return transactions


def summarize_by_city(
        transactions: DataFrame,
) -> DataFrame:
    """Compute event counts, totals and averages by city."""

    # No orderBy("city") to avoid unnecessary sorting costs
    # and ensure fair benchmarking with RDD and Spark SQL.
    return (
        transactions
        .groupBy("city")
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


def top_five_merchants(
        transactions: DataFrame,
) -> DataFrame:
    """Rank merchants by completed P2M payment amounts."""

    payments = filter_transactions(
        transactions,
        transaction_type="P2M",
        status="COMPLETED",
    )

    return (
        payments
        .groupBy("payee_id")
        .agg(
            F.sum("amount_mad").alias("total_mad")
        )
        .orderBy(
            F.col("total_mad").desc(),
            F.col("payee_id").asc(),
        )
        .limit(5)
    )
