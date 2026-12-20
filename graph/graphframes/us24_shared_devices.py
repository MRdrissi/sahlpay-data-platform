"""ST-24-02: find wallets using the same device in the US-23 graph."""

from graphframes import GraphFrame
from pyspark.sql import DataFrame, functions as F

from graph.graphframes.graph_contract import DEVICE, USES_DEVICE, WALLET


SHARED_DEVICE_MOTIF = "(a)-[e1]->(d); (b)-[e2]->(d)"


def find_shared_device_pairs(graph: GraphFrame) -> DataFrame:
    """Return one (device_id, wallet_a, wallet_b) row per unordered pair.

    Keep only unique wallet-device links before matching. A device used
    by n distinct wallets produces n * (n - 1) / 2 pairs, regardless of
    transaction counts. US-23 guarantees unique vertex IDs.
    """
    usage = GraphFrame(
        graph.vertices.select("id", "vertex_type"),
        graph.edges.filter(F.col("relation") == USES_DEVICE)
        .select("src", "dst").distinct(),
    )
    return (
        usage.find(SHARED_DEVICE_MOTIF)
        .filter(
            (F.col("a.vertex_type") == WALLET)
            & (F.col("b.vertex_type") == WALLET)
            & (F.col("d.vertex_type") == DEVICE)
            & (F.col("a.id") < F.col("b.id"))
        )
        .select(
            F.col("d.id").alias("device_id"),
            F.col("a.id").alias("wallet_a"),
            F.col("b.id").alias("wallet_b"),
        )
    )


def summarize_shared_devices(pairs: DataFrame) -> DataFrame:
    """Summarize find_shared_device_pairs output, including both endpoints."""
    wallets = F.array_union(F.collect_set("wallet_a"), F.collect_set("wallet_b"))
    return (
        pairs.groupBy("device_id")
        .agg(
            F.sort_array(wallets).alias("wallets"),
            F.count("*").alias("pair_count"),
        )
        .withColumn("wallet_count", F.size("wallets"))
        .select("device_id", "wallet_count", "pair_count", "wallets")
        .orderBy(F.desc("wallet_count"), F.asc("device_id"))
    )
