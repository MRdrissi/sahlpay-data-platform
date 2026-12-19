"""ST-24-03: directed transfer triangles in the aggregated US-23 graph."""

from graphframes import GraphFrame
from pyspark.sql import DataFrame, functions as F

from graph.graphframes.graph_contract import TRANSFERS_TO, WALLET


TRANSFER_CYCLE_MOTIF = "(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)"


def find_transfer_cycles(graph: GraphFrame) -> DataFrame:
    """Return one (wallet_a, wallet_b, wallet_c) row per directed triangle.

    The smallest ID starts the cycle, preserving the direction a -> b -> c -> a.
    US-23 aggregates transfers over the batch, so this is a structural match
    without constraints on time or amount. It is not a fraud determination.
    """
    wallets = graph.vertices.filter(F.col("vertex_type") == WALLET).select("id")
    # Every pair of positions in a triangle is adjacent. Excluding self-loops
    # therefore requires three different wallets. Repeated payments count once.
    links = (
        graph.edges.filter(F.col("relation") == TRANSFERS_TO)
        .filter(F.col("src") != F.col("dst"))
        .select("src", "dst")
        .distinct()
    )
    transfers = GraphFrame(wallets, links)
    return (
        transfers.find(TRANSFER_CYCLE_MOTIF)
        .filter((F.col("a.id") < F.col("b.id")) & (F.col("a.id") < F.col("c.id")))
        .select(
            F.col("a.id").alias("wallet_a"),
            F.col("b.id").alias("wallet_b"),
            F.col("c.id").alias("wallet_c"),
        )
    )
