"""ST-21-01: generic Gold Delta writer.

Each US-20 KPI is persisted in its own Delta table on MinIO,
written in append mode with a dedicated checkpoint:

    kpi_city_10min    <- aggregate_city_tumbling
    kpi_city_sliding  <- aggregate_city_sliding
    wallet_sessions   <- aggregate_wallet_sessions

A checkpoint stores the offsets and the window state of ONE
query: it is never shared, and test tables never use the
production checkpoints.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery


GOLD_ROOT = "s3a://lake/gold/"
CHECKPOINT_ROOT = "s3a://lake/checkpoints/"

DEFAULT_PROCESSING_TIME = "30 seconds"


@dataclass(frozen=True)
class GoldTable:
    name: str
    path: str
    checkpoint_path: str


GOLD_KPI_CITY_10MIN = GoldTable(
    "kpi_city_10min",
    GOLD_ROOT + "kpi_city_10min/",
    CHECKPOINT_ROOT + "gold_kpi_city_10min/",
)

GOLD_KPI_CITY_SLIDING = GoldTable(
    "kpi_city_sliding",
    GOLD_ROOT + "kpi_city_sliding/",
    CHECKPOINT_ROOT + "gold_kpi_city_sliding/",
)

GOLD_WALLET_SESSIONS = GoldTable(
    "wallet_sessions",
    GOLD_ROOT + "wallet_sessions/",
    CHECKPOINT_ROOT + "gold_wallet_sessions/",
)

# Merchant payments by city and category (CdC Part 6, compliance dashboard).
GOLD_KPI_CITY_CATEGORY = GoldTable(
    "kpi_city_category_10min",
    GOLD_ROOT + "kpi_city_category_10min/",
    CHECKPOINT_ROOT + "gold_kpi_city_category_10min/",
)

GOLD_KPI_CITY_CATEGORY_SLIDING = GoldTable(
    "kpi_city_category_sliding",
    GOLD_ROOT + "kpi_city_category_sliding/",
    CHECKPOINT_ROOT + "gold_kpi_city_category_sliding/",
)

GOLD_TABLES = (
    GOLD_KPI_CITY_10MIN,
    GOLD_KPI_CITY_SLIDING,
    GOLD_WALLET_SESSIONS,
    GOLD_KPI_CITY_CATEGORY,
    GOLD_KPI_CITY_CATEGORY_SLIDING,
)

# Checkpoint path -> id of the query started with it, for the
# queries started by this module in the current Spark session.
_STARTED_CHECKPOINTS = {}


def normalize(path: str) -> str:
    """Compare paths with a single trailing slash."""

    return path.rstrip("/") + "/"


def check_isolated_checkpoint(
        spark,
        table_path: str,
        checkpoint_path: str,
) -> None:
    """Reject a checkpoint that another table or query could use."""

    table = normalize(table_path)
    checkpoint = normalize(checkpoint_path)

    if checkpoint.startswith(table) or table.startswith(checkpoint):
        raise ValueError(
            "Checkpoint and Delta table must be separate directories."
        )

    for gold in GOLD_TABLES:
        own_checkpoint = normalize(gold.checkpoint_path)

        if checkpoint == own_checkpoint and table != normalize(gold.path):
            raise ValueError(
                f"Checkpoint {gold.checkpoint_path} belongs to the "
                f"Gold table {gold.name}: use an isolated checkpoint."
            )

    active_ids = {query.id for query in spark.streams.active}
    running_id = _STARTED_CHECKPOINTS.get(checkpoint)

    if running_id in active_ids:
        raise ValueError(
            f"Checkpoint {checkpoint_path} is already used by "
            "a running query."
        )


def start_gold_delta_sink(
        kpi_df: DataFrame,
        table_path: str,
        checkpoint_path: str,
        *,
        processing_time: str = DEFAULT_PROCESSING_TIME,
        available_now: bool = False,
        query_name: str = None,
) -> StreamingQuery:
    """Write a streaming KPI DataFrame to a Delta table (append).

    Append mode only emits final windows: with the US-20
    watermark, each Gold row is definitive.
    """

    if not kpi_df.isStreaming:
        raise ValueError("Gold Delta sink requires a streaming DataFrame.")

    if not checkpoint_path:
        raise ValueError("Gold Delta sink requires a checkpoint path.")

    check_isolated_checkpoint(
        kpi_df.sparkSession, table_path, checkpoint_path
    )

    writer = (
        kpi_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
    )

    if query_name:
        writer = writer.queryName(query_name)

    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=processing_time)

    query = writer.start(table_path)
    _STARTED_CHECKPOINTS[normalize(checkpoint_path)] = query.id

    return query
