"""ST-20-02: City KPIs using tumbling event-time windows."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.streaming.us20_kpi_contract import (
    EVENT_TIME_COLUMN,
    KPI_WATERMARK,
    TUMBLING_DURATION,
    KPI_CITY_TUMBLING_SCHEMA,
    check_kpi_input,
    kpi_metrics,
)


def aggregate_city_tumbling(
        transactions: DataFrame,
        window_duration: str = TUMBLING_DURATION,
        watermark_delay: str = KPI_WATERMARK,
) -> DataFrame:
    """Aggregate Silver events by city and fixed time window.

    Supports both static and streaming DataFrames.

    Each event belongs to exactly one tumbling window.
    Streaming results are compatible with append mode
    when the watermark closes the corresponding window.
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
        *KPI_CITY_TUMBLING_SCHEMA.fieldNames()
    )