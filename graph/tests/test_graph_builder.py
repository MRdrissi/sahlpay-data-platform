"""ST-23-02: compare the actual graph with the independent ST-23-01 fixture."""

from collections import Counter
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

from graph.graphframes import graph_builder
from graph.graphframes.graph_contract import (
    EDGE_KEY, EDGE_SCHEMA, PAYS_MERCHANT, SILVER_SCHEMA, TRANSFERS_TO,
    USES_DEVICE, VERTEX_SCHEMA,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("SahlPay-US23-GraphBuilder")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


def read_fixture(spark, name, schema):
    path = (FIXTURE / f"{name}.jsonl").as_uri()
    return spark.read.schema(schema).option("mode", "FAILFAST").json(path)


@pytest.fixture(scope="module")
def silver(spark):
    return read_fixture(spark, "transactions", SILVER_SCHEMA)


@pytest.fixture(scope="module")
def graph(silver):
    return graph_builder.build_graph(silver)


@pytest.fixture(scope="module")
def rows(graph):
    # Only the tiny reference graph is collected into Python.
    return tuple(df.collect() for df in graph)


@pytest.mark.parametrize("index,name,schema", [
    (0, "vertices", VERTEX_SCHEMA),
    (1, "edges", EDGE_SCHEMA),
])
def test_exact_fixture(spark, graph, rows, index, name, schema):
    expected = read_fixture(spark, name, schema)
    assert graph[index].dtypes == expected.dtypes
    assert all(None not in row for row in rows[index])
    # Compare all fields and multiplicities independently of partition order.
    assert Counter(rows[index]) == Counter(expected.collect())


def test_unique_vertices_and_no_orphan_edges(rows):
    vertices, edges = rows
    ids = {v.id: v.vid for v in vertices}
    assert len(vertices) == len(ids) == len(set(ids.values())) == 26
    assert len({tuple(e[key] for key in EDGE_KEY) for e in edges}) == len(edges) == 21
    for edge in edges:
        assert ids[edge.src] == edge.src_vid
        assert ids[edge.dst] == edge.dst_vid


def test_stable_after_reordering_and_repartitioning(silver, rows):
    reordered = silver.repartition(3).sortWithinPartitions(F.desc("event_time"))
    rebuilt = graph_builder.build_graph(reordered)
    for df, reference in zip(rebuilt, rows):
        assert Counter(df.collect()) == Counter(reference)


def test_status_rules_and_isolated_merchant(rows):
    vertices, edges = rows
    assert "M-005" in {v.id for v in vertices}
    assert all("M-005" not in (e.src, e.dst) for e in edges)
    usages = [e for e in edges if e.relation == USES_DEVICE]
    assert sum(e.tx_count for e in usages) == 13
    assert all(e.total_mad == 0 for e in usages)
    assert sum(e.tx_count for e in usages if e.src == "W-50001") == 2
    payments = [e for e in edges if e.relation == PAYS_MERCHANT and e.dst == "M-004"]
    assert [(e.tx_count, e.total_mad) for e in payments] == [(1, Decimal("80.00"))]
    assert sum(e.total_mad for e in edges) == Decimal("945.00")


def test_aggregation_preserves_cents_and_direction(silver):
    pair = silver.filter(F.col("payer_wallet") == "W-88101").withColumn(
        "amount_mad",
        F.when(F.col("tx_id") == "TX-0000000004", "0.10")
        .otherwise("0.20").cast("decimal(18,2)"),
    )
    _, edges = graph_builder.build_graph(pair)
    transfer, = edges.filter(F.col("relation") == TRANSFERS_TO).collect()
    assert (transfer.src, transfer.dst) == ("W-88101", "W-88102")
    assert (transfer.tx_count, transfer.total_mad) == (2, Decimal("0.30"))
    assert (transfer.last_seen - transfer.first_seen).total_seconds() == 180


def test_collision_stops_construction(silver, monkeypatch):
    monkeypatch.setattr(graph_builder, "stable_vid", lambda _: F.lit(7).cast("long"))
    with pytest.raises(ValueError, match="collision"):
        graph_builder.build_graph(silver)


def test_invalid_endpoint_is_rejected(silver):
    invalid = silver.withColumn("device_id", F.lit(None).cast("string"))
    with pytest.raises(ValueError, match="Invalid Silver event"):
        graph_builder.build_graph(invalid)


def test_missing_column_is_rejected(silver):
    with pytest.raises(ValueError, match="payee_id"):
        graph_builder.build_graph(silver.drop("payee_id"))


def test_empty_silver(silver, graph):
    empty = graph_builder.build_graph(silver.limit(0))
    for df, reference in zip(empty, graph):
        assert df.dtypes == reference.dtypes
        assert df.isEmpty()
