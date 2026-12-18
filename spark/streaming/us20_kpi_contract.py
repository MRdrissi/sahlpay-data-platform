"""ST-20-01: Shared contracts and metrics for streaming KPIs.

Input:
    US-19 Silver streaming transactions.

Output:
    City tumbling KPIs.
    City sliding KPIs.
    Wallet session KPIs.

Aggregation expressions reuse the amount metrics from US-17.
No streaming query or sink is started by this module.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DecimalType,
    LongType,
)

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.us17_aggregations import amount_metrics


# Event-time configuration.
EVENT_TIME_COLUMN = "event_time"
KPI_WATERMARK = "10 minutes"


# Window configuration.
TUMBLING_DURATION = "10 minutes"

SLIDING_DURATION = "10 minutes"
SLIDING_STEP = "5 minutes"

SESSION_GAP = "5 minutes"


# Stable metric data types.
TOTAL_AMOUNT_TYPE = DecimalType(28, 2)
AVERAGE_AMOUNT_TYPE = DecimalType(18, 2)
REJECTION_RATE_TYPE = DecimalType(5, 2)


# Shared aggregation fields.
KPI_METRIC_FIELDS = (
    StructField("event_count", LongType(), False),
    StructField("total_mad", TOTAL_AMOUNT_TYPE, True),
    StructField("average_mad", AVERAGE_AMOUNT_TYPE, True),
    StructField("completed_count", LongType(), False),
    StructField("rejected_count", LongType(), False),
    StructField("rejection_rate", REJECTION_RATE_TYPE, True),
)


# City tumbling window output.
KPI_CITY_TUMBLING_SCHEMA = StructType([
    StructField("window_start", TimestampType(), True),
    StructField("window_end", TimestampType(), True),
    StructField("city", StringType(), True),
    *KPI_METRIC_FIELDS,
])


# City sliding window output.
KPI_CITY_SLIDING_SCHEMA = StructType([
    StructField("window_start", TimestampType(), True),
    StructField("window_end", TimestampType(), True),
    StructField("city", StringType(), True),
    *KPI_METRIC_FIELDS,
])


# Wallet session output.
WALLET_SESSION_SCHEMA = StructType([
    StructField("session_start", TimestampType(), True),
    StructField("session_end", TimestampType(), True),
    StructField("payer_wallet", StringType(), True),
    StructField("session_duration_seconds", LongType(), True),
    *KPI_METRIC_FIELDS,
])


def check_kpi_input(transactions: DataFrame) -> None:
    """Validate the shared Silver input contract.

    Column order and nullability metadata are not enforced,
    because partitioned Parquet reads may change them.
    """

    actual_types = {
        field.name: field.dataType
        for field in transactions.schema.fields
    }

    missing = [
        field.name
        for field in SILVER_CLEAN_SCHEMA.fields
        if field.name not in actual_types
    ]

    if missing:
        raise ValueError(
            f"Missing Silver columns: {', '.join(missing)}"
        )

    invalid_types = [
        field.name
        for field in SILVER_CLEAN_SCHEMA.fields
        if actual_types[field.name] != field.dataType
    ]

    if invalid_types:
        raise ValueError(
            f"Invalid Silver column types: "
            f"{', '.join(invalid_types)}"
        )


def kpi_metrics() -> list:
    """Return reusable KPI aggregation expressions.

    All valid Silver events contribute to amount metrics.

    Rejection rate is a percentage:
        rejected events / all events * 100

    Monetary averages and rejection rates are rounded
    using HALF_UP to two decimal places.
    """

    count, total, average = amount_metrics()

    completed = F.count(
        F.when(F.col("status") == "COMPLETED", 1)
    )

    rejected = F.count(
        F.when(F.col("status") == "REJECTED", 1)
    )

    total_events = F.count("*")

    rejection_rate = (
        F.when(
            total_events > 0,
            F.round(
                rejected.cast("decimal(20,0)")
                * F.lit(100)
                / total_events.cast("decimal(20,0)"),
                2,
                ),
            )
        .otherwise(F.lit(None))
        .cast(REJECTION_RATE_TYPE)
        .alias("rejection_rate")
    )

    return [
        count,
        total.cast(TOTAL_AMOUNT_TYPE).alias("total_mad"),
        average.cast(AVERAGE_AMOUNT_TYPE).alias("average_mad"),
        completed.alias("completed_count"),
        rejected.alias("rejected_count"),
        rejection_rate,
    ]