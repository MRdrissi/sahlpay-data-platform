"""ST-27-02: apply the US-27 rules to the graph and return one table of signals.

``detect_anomalies`` runs the US-24 detectors (GraphFrames motifs and degrees),
then ``apply_rules`` keeps what passes the thresholds and writes every signal
with the same columns:

    anomaly_type  STRING         shared_device | collector | transfer_cycle
    entity_id     STRING         device, collector wallet, or first wallet of the cycle
    members       ARRAY<STRING>  sorted wallets involved
    score         DOUBLE         measure / threshold, >= 1 for every signal
    evidence      STRING         readable reason

A signal is a suspicion for an analyst, not a fraud decision.
"""

from graphframes import GraphFrame
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from graph.graphframes.graph_contract import TRANSFERS_TO
from graph.graphframes.us24_cycles import find_transfer_cycles
from graph.graphframes.us24_degrees import rank_collectors
from graph.graphframes.us24_shared_devices import (
    find_shared_device_pairs, summarize_shared_devices,
)
from graph.graphframes.us27_rules import (
    COLLECTOR, DEFAULT_RULES, SHARED_DEVICE, TRANSFER_CYCLE, AnomalyRules,
)


SIGNAL_SCHEMA = StructType([
    StructField("anomaly_type", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("members", ArrayType(StringType(), True), False),
    StructField("score", DoubleType(), False),
    StructField("evidence", StringType(), False),
])
SIGNAL_COLUMNS = SIGNAL_SCHEMA.fieldNames()


def _signals(frame: DataFrame) -> DataFrame:
    return frame.select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in SIGNAL_SCHEMA]
    )


def shared_device_signals(devices: DataFrame, rules: AnomalyRules) -> DataFrame:
    """devices: summarize_shared_devices output (device_id, wallet_count, wallets)."""
    limit = rules.min_wallets_per_device
    return _signals(
        devices.filter(F.col("wallet_count") >= limit)
        .select(
            F.lit(SHARED_DEVICE).alias("anomaly_type"),
            F.col("device_id").alias("entity_id"),
            F.sort_array("wallets").alias("members"),
            (F.col("wallet_count") / F.lit(limit)).alias("score"),
            F.format_string("%d wallets on one device (threshold >= %d)",
                            F.col("wallet_count"), F.lit(limit)).alias("evidence"),
        )
    )


def collector_signals(collectors: DataFrame, edges: DataFrame, rules: AnomalyRules) -> DataFrame:
    """collectors: rank_collectors output (id, in_degree, tx_count, total_mad, average_mad)."""
    payers = (
        edges.filter(F.col("relation") == TRANSFERS_TO)
        .groupBy(F.col("dst").alias("id"))
        .agg(F.sort_array(F.collect_set("src")).alias("members"))
    )
    average = F.col("average_mad").cast("double")
    return _signals(
        collectors.filter(
            (F.col("in_degree") >= rules.min_distinct_payers)
            & (average <= F.lit(rules.max_avg_amount_mad))
        )
        .join(payers, "id")
        .select(
            F.lit(COLLECTOR).alias("anomaly_type"),
            F.col("id").alias("entity_id"),
            "members",
            (F.col("in_degree") / F.lit(rules.min_distinct_payers)).alias("score"),
            F.format_string(
                "%d distinct payers, %d transfers, avg %.2f MAD "
                "(thresholds >= %d payers, <= %.2f MAD)",
                F.col("in_degree"), F.col("tx_count"), average,
                F.lit(rules.min_distinct_payers), F.lit(rules.max_avg_amount_mad),
            ).alias("evidence"),
        )
    )


def cycle_signals(cycles: DataFrame, edges: DataFrame, rules: AnomalyRules) -> DataFrame:
    """cycles: find_transfer_cycles output (wallet_a, wallet_b, wallet_c)."""
    transfers = edges.filter(F.col("relation") == TRANSFERS_TO).select("src", "dst", "tx_count", "total_mad")

    def leg(name, src, dst):
        t = transfers.alias(name)
        return t, (F.col(f"{name}.src") == F.col(src)) & (F.col(f"{name}.dst") == F.col(dst))

    ab, on_ab = leg("ab", "wallet_a", "wallet_b")
    bc, on_bc = leg("bc", "wallet_b", "wallet_c")
    ca, on_ca = leg("ca", "wallet_c", "wallet_a")
    weakest = F.least("ab.tx_count", "bc.tx_count", "ca.tx_count")
    amount = (F.col("ab.total_mad") + F.col("bc.total_mad") + F.col("ca.total_mad")).cast("double")
    return _signals(
        cycles.join(ab, on_ab).join(bc, on_bc).join(ca, on_ca)
        .filter(weakest >= rules.min_cycle_transfers)
        .select(
            F.lit(TRANSFER_CYCLE).alias("anomaly_type"),
            F.col("wallet_a").alias("entity_id"),
            F.sort_array(F.array("wallet_a", "wallet_b", "wallet_c")).alias("members"),
            (weakest / F.lit(rules.min_cycle_transfers)).alias("score"),
            F.format_string(
                "%s -> %s -> %s -> %s, min %d transfers per edge, %.2f MAD in total "
                "(threshold >= %d)",
                "wallet_a", "wallet_b", "wallet_c", "wallet_a", weakest, amount,
                F.lit(rules.min_cycle_transfers),
            ).alias("evidence"),
        )
    )


def apply_rules(
        edges: DataFrame,
        devices: DataFrame,
        collectors: DataFrame,
        cycles: DataFrame,
        rules: AnomalyRules = DEFAULT_RULES,
) -> DataFrame:
    """Pure DataFrame part: thresholds and common format, on precomputed detector outputs."""
    rules.validate()
    return (
        shared_device_signals(devices, rules)
        .unionByName(collector_signals(collectors, edges, rules))
        .unionByName(cycle_signals(cycles, edges, rules))
        .orderBy("anomaly_type", F.desc("score"), "entity_id")
    )


def detector_outputs(graph: GraphFrame, cache: bool = False) -> tuple:
    """US-24 detector outputs (edges, devices, collectors, cycles); no threshold involved.

    With cache=True they are materialised once, so that many rule sets can be
    applied cheaply (ST-27-03 sensitivity analysis).
    """
    outputs = (
        graph.edges,
        summarize_shared_devices(find_shared_device_pairs(graph)),
        rank_collectors(graph),
        find_transfer_cycles(graph),
    )
    if cache:
        outputs = tuple(frame.cache() for frame in outputs)
        for frame in outputs:
            frame.count()
    return outputs


def detect_anomalies(graph: GraphFrame, rules: AnomalyRules = DEFAULT_RULES) -> DataFrame:
    """Run the US-24 detectors on the graph, then apply the US-27 rules."""
    return apply_rules(*detector_outputs(graph), rules)
