"""ST-23-01: shared batch graph contract for GraphFrames and GraphX."""

from pyspark.sql import Column, functions as F
from pyspark.sql.types import (
    DecimalType, LongType, StringType, StructField, StructType, TimestampType,
)

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.batch.us12_export import SILVER_PATH


SILVER_HISTORY_PATH = SILVER_PATH
GRAPH_ROOT = "s3a://lake/silver/graph/"
VERTICES_PATH = GRAPH_ROOT + "vertices/"
EDGES_PATH = GRAPH_ROOT + "edges/"

WALLET, DEVICE, MERCHANT = "wallet", "device", "merchant"
VERTEX_TYPES = (WALLET, DEVICE, MERCHANT)

USES_DEVICE = "USES_DEVICE"
TRANSFERS_TO = "TRANSFERS_TO"
PAYS_MERCHANT = "PAYS_MERCHANT"
RELATION_TYPES = (USES_DEVICE, TRANSFERS_TO, PAYS_MERCHANT)
MONEY_FLOW_STATUS = "COMPLETED"
EDGE_KEY = ("src", "dst", "relation")
EDGE_AMOUNT_TYPE = DecimalType(28, 2)
VID_HEX_LENGTH = 15

# US-12 batch Silver. Keep the shared ten-column schema unchanged.
SILVER_SCHEMA = StructType([
    *TRANSACTION_SCHEMA.fields,
    StructField("amount_band", StringType(), True),
])

VERTEX_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("vid", LongType(), False),
    StructField("vertex_type", StringType(), False),
])

EDGE_SCHEMA = StructType([
    StructField("src", StringType(), False),
    StructField("dst", StringType(), False),
    StructField("src_vid", LongType(), False),
    StructField("dst_vid", LongType(), False),
    StructField("relation", StringType(), False),
    StructField("tx_count", LongType(), False),
    StructField("total_mad", EDGE_AMOUNT_TYPE, False),
    StructField("first_seen", TimestampType(), False),
    StructField("last_seen", TimestampType(), False),
])


def stable_vid(identifier: str | Column) -> Column:
    """First 60 bits of SHA-256 over the exact UTF-8 business ID.

    Check uniqueness over all distinct IDs before publishing any graph.
    """
    prefix = F.substring(F.sha2(identifier, 256), 1, VID_HEX_LENGTH)
    return F.conv(prefix, 16, 10).cast(LongType())
