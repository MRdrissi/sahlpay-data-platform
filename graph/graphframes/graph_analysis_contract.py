"""ST-28-01. Shared Spark/Arrow contract for graph signals in Gold.

Read the dataset root with Hive partition discovery. Spark stores anomaly_type
in the directory name. The order of members does not encode edge direction.
Parquet readers may mark fields nullable. The writer rejects missing values.
"""

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType, DecimalType, DoubleType, LongType, StringType, StructField,
    StructType, TimestampType,
)

from graph.graphframes.us27_rules import ANOMALY_TYPES


GRAPH_ANALYSIS_PATH = "s3a://lake/gold/graph_analysis/"
GRAPH_ANALYSIS_TEST_ROOT = "s3a://lake/_tests/us28/"
RULE_VERSION = "us27-v1"

ANALYSIS_EDGE_SCHEMA = StructType([
    StructField("src", StringType()),
    StructField("dst", StringType()),
    StructField("relation", StringType()),
    StructField("tx_count", LongType()),
    StructField("total_mad", DecimalType(28, 2)),
])

GRAPH_ANALYSIS_SCHEMA = StructType([
    StructField("anomaly_type", StringType()),
    StructField("entity_id", StringType()),
    StructField("members", ArrayType(StringType())),
    StructField("edges", ArrayType(ANALYSIS_EDGE_SCHEMA)),
    StructField("score", DoubleType()),
    StructField("rule_version", StringType()),
    StructField("detected_at", TimestampType()),
])
_COLUMNS = GRAPH_ANALYSIS_SCHEMA.fieldNames()


def _align(frame: DataFrame) -> DataFrame:
    """Check names and nested SQL types without assuming partition column order."""
    expected = {f.name: f.dataType.simpleString() for f in GRAPH_ANALYSIS_SCHEMA}
    if len(frame.columns) != len(expected) or dict(frame.dtypes) != expected:
        raise ValueError(f"Invalid graph_analysis schema: {frame.dtypes}")
    return frame.select(*_COLUMNS)


def _blank(value):
    return value.isNull() | (F.length(F.trim(value)) == 0)


def _bad_edge(edge):
    return (
        edge.isNull() | _blank(edge.src) | _blank(edge.dst)
        | edge.relation.isNull() | ~edge.relation.isin("USES_DEVICE", "TRANSFERS_TO")
        | edge.tx_count.isNull() | (edge.tx_count < 1)
        | edge.total_mad.isNull() | (edge.total_mad < 0)
    )


def write_graph_analysis(frame: DataFrame, path: str) -> None:
    """Replace a complete snapshot. Require an explicit, dedicated destination."""
    if frame.isStreaming:
        raise ValueError("graph_analysis requires a batch DataFrame")
    if not path or not path.strip():
        raise ValueError("Missing graph_analysis path")
    data = _align(frame)
    members, edges, score = F.col("members"), F.col("edges"), F.col("score")
    invalid = (
        F.col("anomaly_type").isNull() | ~F.col("anomaly_type").isin(*ANOMALY_TYPES)
        | _blank(F.col("entity_id")) | _blank(F.col("rule_version"))
        | F.col("detected_at").isNull()
        | score.isNull() | F.isnan(score) | (score < 1.0) | (score == float("inf"))
        | members.isNull() | (F.size(members) == 0) | F.exists(members, _blank)
        | (F.size(F.array_distinct(members)) != F.size(members))
        | edges.isNull() | (F.size(edges) == 0) | F.exists(edges, _bad_edge)
    )
    # Check all rows before overwrite. An empty partitioned write leaves no
    # Parquet schema for the dashboard to discover.
    stats = data.agg(F.count("*"), F.count(F.when(invalid, 1))).first()
    if not stats[0] or stats[1]:
        raise ValueError(f"Invalid graph_analysis snapshot: rows={stats[0]}, invalid={stats[1]}")

    conf = data.sparkSession.conf
    key = "spark.sql.parquet.outputTimestampType"
    previous = conf.get(key)
    try:
        # Arrow reads TIMESTAMP_MICROS as timestamp[us, tz=UTC].
        conf.set(key, "TIMESTAMP_MICROS")
        (data.write.mode("overwrite")
         .option("partitionOverwriteMode", "static")
         .partitionBy("anomaly_type").parquet(path))
    finally:
        conf.set(key, previous)


def read_graph_analysis(
    spark: SparkSession, path: str = GRAPH_ANALYSIS_PATH,
) -> DataFrame:
    """Infer physical fields and partition values, check types, restore column order."""
    return _align(spark.read.parquet(path))
