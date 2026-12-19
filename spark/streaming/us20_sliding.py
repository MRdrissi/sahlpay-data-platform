"""ST-20-03: City KPIs using sliding event-time windows."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.streaming.us20_kpi_contract import (
    EVENT_TIME_COLUMN,
    KPI_WATERMARK,
    SLIDING_DURATION,
    SLIDING_STEP,
    KPI_CITY_SLIDING_SCHEMA,
    check_kpi_input,
    kpi_metrics,
)


def aggregate_city_sliding(
        transactions: DataFrame,
        window_duration: str = SLIDING_DURATION,
        slide_duration: str = SLIDING_STEP,
        watermark_delay: str = KPI_WATERMARK,
) -> DataFrame:
    """Aggregate Silver events by city and sliding window.

    The default configuration uses 10-minute windows
    sliding every 5 minutes.

    Supports static and streaming DataFrames.
    """

    check_kpi_input(transactions)

    aggregated = (
        transactions
        .withWatermark(
            EVENT_TIME_COLUMN,
            watermark_delay,
        )
        .groupBy(
            F.window(
                F.col(EVENT_TIME_COLUMN),
                window_duration,
                slide_duration,
            ).alias("window"),
            F.col("city"),
        )
        .agg(*kpi_metrics())
    )

    result = (
        aggregated
        .withColumn(
            "window_start",
            F.col("window.start"),
        )
        .withColumn(
            "window_end",
            F.col("window.end"),
        )
    )

    return result.select(
        *KPI_CITY_SLIDING_SCHEMA.fieldNames()
    )
