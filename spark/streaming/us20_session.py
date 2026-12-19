"""ST-20-04: Wallet KPIs using event-time session windows."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.streaming.us20_kpi_contract import (
    EVENT_TIME_COLUMN,
    KPI_WATERMARK,
    SESSION_GAP,
    WALLET_SESSION_SCHEMA,
    check_kpi_input,
    kpi_metrics,
)


def aggregate_wallet_sessions(
        transactions: DataFrame,
        session_gap: str = SESSION_GAP,
        watermark_delay: str = KPI_WATERMARK,
) -> DataFrame:
    """Aggregate Silver transactions into wallet sessions.

    A session expands while events remain within the
    configured inactivity gap.

    Session duration includes the closing inactivity gap.

    Supports static and streaming DataFrames.
    Streaming results are compatible with append mode.
    """

    check_kpi_input(transactions)

    aggregated = (
        transactions
        .withWatermark(
            EVENT_TIME_COLUMN,
            watermark_delay,
        )
        .groupBy(
            F.session_window(
                F.col(EVENT_TIME_COLUMN),
                session_gap,
            ).alias("session"),
            F.col("payer_wallet"),
        )
        .agg(*kpi_metrics())
    )

    result = (
        aggregated
        .withColumn(
            "session_start",
            F.col("session.start"),
        )
        .withColumn(
            "session_end",
            F.col("session.end"),
        )
        .withColumn(
            "session_duration_seconds",
            F.floor(
                (
                        F.unix_micros("session_end")
                        - F.unix_micros("session_start")
                ) / F.lit(1_000_000)
            ).cast("long"),
        )
    )

    return result.select(
        *WALLET_SESSION_SCHEMA.fieldNames()
    )