"""US-10: Business analytics using Spark SQL."""

from pyspark.sql import DataFrame, SparkSession


TRANSACTIONS_VIEW = "sahlpay_transactions"


def register_transactions_view(
        transactions: DataFrame,
        view_name: str = TRANSACTIONS_VIEW,
) -> None:
    """Register transactions as a temporary SQL view."""

    transactions.createOrReplaceTempView(view_name)


def filter_transactions(
        spark: SparkSession,
        transaction_type: str | None = None,
        status: str | None = None,
        city: str | None = None,
        *,
        view_name: str = TRANSACTIONS_VIEW,
) -> DataFrame:
    """Keep events matching all provided criteria."""

    conditions = []
    parameters = {"view_name": view_name}

    if transaction_type is not None:
        conditions.append("type = :transaction_type")
        parameters["transaction_type"] = transaction_type

    if status is not None:
        conditions.append("status = :status")
        parameters["status"] = status

    if city is not None:
        conditions.append("LOWER(city) = :city")
        parameters["city"] = city.lower()

    query = "SELECT * FROM IDENTIFIER(:view_name)"

    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    return spark.sql(query, args=parameters)


def summarize_by_city(
        spark: SparkSession,
        view_name: str = TRANSACTIONS_VIEW,
) -> DataFrame:
    """Compute event counts, totals and averages by city."""

    # No ORDER BY city to avoid unnecessary sorting costs
    # and ensure fair benchmarking with RDD and DataFrames.
    return spark.sql(
        """
        SELECT
            city,
            COUNT(*) AS event_count,
            SUM(amount_mad) AS total_mad,
            ROUND(
                    AVG(CAST(amount_mad AS DECIMAL(24, 8))),
                    2
            ) AS average_mad
        FROM IDENTIFIER(:view_name)
        GROUP BY city
        """,
        args={"view_name": view_name},
    )


def top_five_merchants(
        spark: SparkSession,
        view_name: str = TRANSACTIONS_VIEW,
) -> DataFrame:
    """Rank merchants by completed P2M payment amounts."""

    return spark.sql(
        """
        SELECT
            payee_id,
            SUM(amount_mad) AS total_mad
        FROM IDENTIFIER(:view_name)
        WHERE type = 'P2M'
          AND status = 'COMPLETED'
        GROUP BY payee_id
        ORDER BY total_mad DESC, payee_id ASC
            LIMIT 5
        """,
        args={"view_name": view_name},
    )
