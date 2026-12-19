"""ST-19-02: Validation and deduplication for the streaming Silver layer.

Pipeline:
    filter_required_fields -> filter_business_values      (US-12)
    -> withWatermark("event_time", DEDUP_WATERMARK)
    -> dropDuplicatesWithinWatermark(DEDUP_KEY)

The same function accepts static and streaming DataFrames. Spark 3.5
rejects dropDuplicatesWithinWatermark on batch data, so a static
DataFrame uses dropDuplicates on the same key, without watermark.

Streaming behaviour, measured on the fixtures (watermark
W = max(event_time) - delay, computed at the end of each micro-batch;
a key is kept in state until W passes event_time + delay, and expired
keys are evicted at the end of the micro-batch):
- A duplicate whose key is still in state is removed, even if its
  event_time is already older than the current W.
- A row older than W whose key is no longer in state is dropped as
  late (numRowsDroppedByWatermark), duplicate or not. Exact duplicates
  arriving after eviction therefore never reach Silver.
- Only a pair (tx_id, status) repeated with an event_time more than
  `delay` apart from the first occurrence could be kept twice. The
  producer emits exact copies, so this case is documented only.
"""

from pyspark.sql import DataFrame

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.batch.us12_cleaning import (
    filter_business_values,
    filter_required_fields,
)
from spark.streaming.silver_contract import DEDUP_KEY, DEDUP_WATERMARK


def validate_and_deduplicate(
        df: DataFrame,
        watermark_delay: str = DEDUP_WATERMARK,
) -> DataFrame:
    """Drop invalid transactions, then keep one row per (tx_id, status).

    Accept a static or streaming DataFrame following TRANSACTION_SCHEMA.
    Filters run before the watermark so that invalid rows cannot move it.
    """

    missing = [
        name for name in TRANSACTION_SCHEMA.fieldNames()
        if name not in df.columns
    ]
    if missing:
        raise ValueError(f"Missing columns: {', '.join(missing)}")

    valid = filter_business_values(filter_required_fields(df))

    if not valid.isStreaming:
        # Spark 3.5 rejects dropDuplicatesWithinWatermark on batch data.
        return valid.dropDuplicates(list(DEDUP_KEY))

    return (
        valid
        .withWatermark("event_time", watermark_delay)
        .dropDuplicatesWithinWatermark(list(DEDUP_KEY))
    )
