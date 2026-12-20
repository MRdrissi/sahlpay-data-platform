"""ST-24-01: GraphFrames degrees and incoming transfer statistics.

Input follows US-23: one vertex per id, one edge per (src, dst, relation).
All functions return Spark DataFrames and leave persistence to the caller.
"""

from graphframes import GraphFrame
from pyspark.sql import DataFrame, functions as F

from graph.graphframes.graph_contract import RELATION_TYPES, TRANSFERS_TO, WALLET


DEGREE_COLUMNS = ("in_degree", "out_degree", "degree")


def compute_degrees(graph: GraphFrame, relation: str | None = None) -> DataFrame:
    """Compute all three degrees, optionally restricted to one relation.

    GraphFrames omits vertices with no matching incident edges. Anchor the
    joins on the original vertex table to keep isolated vertices as zeros.
    """
    if relation is not None and relation not in RELATION_TYPES:
        raise ValueError(f"Unknown relation {relation!r}. Expected one of {RELATION_TYPES}")
    selected = graph if relation is None else graph.filterEdges(F.col("relation") == relation)
    return (
        graph.vertices.select("id", "vid", "vertex_type")
        .join(selected.inDegrees.withColumnRenamed("inDegree", "in_degree"), "id", "left")
        .join(selected.outDegrees.withColumnRenamed("outDegree", "out_degree"), "id", "left")
        .join(selected.degrees, "id", "left")
        .fillna(0, subset=list(DEGREE_COLUMNS))
    )


def rank_vertices(degrees: DataFrame, metric: str = "degree") -> DataFrame:
    """Order compute_degrees output by descending degree and then by ID."""
    if metric not in DEGREE_COLUMNS:
        raise ValueError(f"Unknown metric {metric!r}. Expected one of {DEGREE_COLUMNS}")
    return degrees.orderBy(F.desc(metric), F.asc("id"))


def rank_collectors(graph: GraphFrame) -> DataFrame:
    """Rank receiving wallets by distinct payers, with no fraud threshold.

    Each US-23 transfer edge represents one payer-recipient pair. Its
    tx_count may exceed one, so compute the mean per transfer, not per edge.
    """
    transfers = graph.filterEdges(F.col("relation") == TRANSFERS_TO)
    incoming = transfers.inDegrees.withColumnRenamed("inDegree", "in_degree")
    amounts = (
        transfers.edges.groupBy("dst")
        .agg(
            F.sum("tx_count").alias("tx_count"),
            F.sum("total_mad").alias("total_mad"),
        )
        .withColumnRenamed("dst", "id")
        .withColumn(
            "average_mad",
            (F.col("total_mad") / F.col("tx_count")).cast("decimal(18,2)"),
        )
    )
    return (
        graph.vertices.filter(F.col("vertex_type") == WALLET)
        .select("id", "vid")
        .join(incoming, "id")
        .join(amounts, "id")
        .orderBy(F.desc("in_degree"), F.asc("id"))
    )
