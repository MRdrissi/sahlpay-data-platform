"""ST-19-04: Parquet sink of the streaming Silver layer.

Chain:
    parse_transactions (US-15)
    -> validate_and_deduplicate (ST-19-02)
    -> enrich_transactions (ST-19-03)
    -> Parquet append, partitioned by city / event_date,
       with a dedicated checkpoint (model: US-16 Bronze sink)

Deduplication is stateful: fix spark.sql.shuffle.partitions before the
first start, the value is then stored in the checkpoint.
"""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from spark.streaming.silver_contract import (
    PARTITION_COLUMNS,
    SILVER_CHECKPOINT_PATH,
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)
from spark.streaming.silver_dedup import validate_and_deduplicate
from spark.streaming.silver_enrichment import enrich_transactions


def to_silver(transactions: DataFrame, merchants: DataFrame) -> DataFrame:
    """Validate, deduplicate and enrich parsed transactions."""

    return enrich_transactions(
        validate_and_deduplicate(transactions), merchants
    )


def start_silver_sink(
        silver_df: DataFrame,
        *,
        destination_path: str = SILVER_CLEAN_PATH,
        checkpoint_path: str = SILVER_CHECKPOINT_PATH,
        processing_time: str = "10 seconds",
        available_now: bool = False,
) -> StreamingQuery:
    """Start the partitioned Parquet sink of Silver transactions.

    Use the production paths by default. Tests must provide an
    isolated destination and checkpoint.
    """

    if not silver_df.isStreaming:
        raise ValueError("Silver sink requires a streaming DataFrame.")

    if (
            destination_path != SILVER_CLEAN_PATH
            and checkpoint_path == SILVER_CHECKPOINT_PATH
    ):
        raise ValueError(
            "A custom destination requires an isolated checkpoint path."
        )

    writer = (
        silver_df.select(*SILVER_CLEAN_SCHEMA.fieldNames())
        .writeStream
        .format("parquet")
        .outputMode("append")
        .partitionBy(*PARTITION_COLUMNS)
        .option("path", destination_path)
        .option("checkpointLocation", checkpoint_path)
    )

    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=processing_time)

    return writer.start()
