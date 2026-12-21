"""Merchant payments KPIs by city and merchant category, in tumbling
(10 min) and sliding (10 min every 5 min) windows, like the city KPIs.

CdC Part 6: analytical view "par ville et par type de commercant".
Only P2M events carry a merchant_category (Silver enrichment with the
merchants reference); P2P transfers are left out.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from spark.streaming.us20_kpi_contract import (
    EVENT_TIME_COLUMN,
    KPI_METRIC_FIELDS,
    KPI_WATERMARK,
    SLIDING_DURATION,
    SLIDING_STEP,
    TUMBLING_DURATION,
    check_kpi_input,
    kpi_metrics,
)


KPI_CITY_CATEGORY_SCHEMA = StructType([
    StructField("window_start", TimestampType(), True),
    StructField("window_end", TimestampType(), True),
    StructField("city", StringType(), True),
    StructField("merchant_category", StringType(), True),
    *KPI_METRIC_FIELDS,
])


def aggregate_city_category(
        transactions: DataFrame,
        window_duration: str = TUMBLING_DURATION,
        watermark_delay: str = KPI_WATERMARK,
        slide_duration: str = None,
) -> DataFrame:
    """Aggregate merchant payments by window, city and merchant category.

    Tumbling windows by default; sliding windows with slide_duration.
    Same metrics, watermark and append semantics as the city KPIs.
    """

    check_kpi_input(transactions)

    window = (
        F.window(F.col(EVENT_TIME_COLUMN), window_duration, slide_duration)
        if slide_duration else F.window(F.col(EVENT_TIME_COLUMN), window_duration)
    )
    aggregated = (
        transactions
        .withWatermark(EVENT_TIME_COLUMN, watermark_delay)
        .where((F.col("type") == "P2M") & F.col("merchant_category").isNotNull())
        .groupBy(
            window.alias("window"),
            F.col("city"),
            F.col("merchant_category"),
        )
        .agg(*kpi_metrics())
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
    )

    return aggregated.select(*KPI_CITY_CATEGORY_SCHEMA.fieldNames())


def aggregate_city_category_sliding(
        transactions: DataFrame,
        window_duration: str = SLIDING_DURATION,
        slide_duration: str = SLIDING_STEP,
        watermark_delay: str = KPI_WATERMARK,
) -> DataFrame:
    """Same as aggregate_city_category, in 10-minute windows every 5 minutes."""

    return aggregate_city_category(
        transactions, window_duration, watermark_delay, slide_duration,
    )
