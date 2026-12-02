"""US-10: Merchant enrichment and revenue aggregations."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def enrich_p2m_transactions(
        transactions: DataFrame,
        merchants: DataFrame,
) -> DataFrame:
    """Enrich P2M events using a left join.

    The merchant reference must contain unique,
    non-null merchant identifiers.
    """

    payments = transactions.filter(
        F.col("type") == "P2M"
    )

    return (
        payments.alias("t")
        .join(
            merchants.alias("m"),
            F.col("t.payee_id") == F.col("m.merchant_id"),
            how="left",
            )
        .select(
            "t.*",
            F.col("m.merchant_id"),
            F.col("m.name").alias("merchant_name"),
            F.col("m.city").alias("merchant_city"),
            F.col("m.category").alias("merchant_category"),
            F.col("m.latitude").alias("merchant_latitude"),
            F.col("m.longitude").alias("merchant_longitude"),
        )
    )


def completed_matched_payments(
        enriched: DataFrame,
) -> DataFrame:
    """Keep completed payments with a known merchant."""

    return enriched.filter(
        (F.col("status") == "COMPLETED")
        & F.col("merchant_id").isNotNull()
    )


def unmatched_payments(enriched: DataFrame) -> DataFrame:
    """Identify payments without a merchant reference."""

    return enriched.filter(
        F.col("merchant_id").isNull()
    )


def summarize_revenue_by_category(
        enriched: DataFrame,
) -> DataFrame:
    """Compute completed payment revenue by merchant category."""

    return (
        completed_matched_payments(enriched)
        .groupBy("merchant_category")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount_mad").alias("total_mad"),
        )
        .orderBy("merchant_category")
    )


def summarize_revenue_by_city(
        enriched: DataFrame,
) -> DataFrame:
    """Compute completed payment revenue by merchant city."""

    return (
        completed_matched_payments(enriched)
        .groupBy("merchant_city")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount_mad").alias("total_mad"),
        )
        .orderBy("merchant_city")
    )
