"""ST-23-01: validate the committed fixture independently of build_graph()."""

import json
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

from graph.fixtures.us23.generate_fixture import generate
from graph.graphframes.graph_contract import (
    DEVICE, EDGE_KEY, EDGE_SCHEMA, EDGES_PATH, MERCHANT, MONEY_FLOW_STATUS,
    PAYS_MERCHANT, SILVER_HISTORY_PATH, SILVER_SCHEMA, TRANSFERS_TO,
    USES_DEVICE, VERTEX_SCHEMA, VERTICES_PATH, WALLET, stable_vid,
)
from spark.batch.dataframe_loader import TRANSACTION_SCHEMA


ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
SCHEMAS = {"transactions": SILVER_SCHEMA, "vertices": VERTEX_SCHEMA, "edges": EDGE_SCHEMA}
EXPECTED = json.loads((ROOT / "expected_metrics.json").read_text(encoding="utf-8"))


def records(name):
    lines = (ROOT / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


EVENTS, VERTICES, EDGES = map(records, SCHEMAS)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("SahlPay-US23-Contract")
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


def test_paths_and_contract():
    assert SILVER_HISTORY_PATH == "s3a://lake/silver/transactions_history/"
    assert VERTICES_PATH == "s3a://lake/silver/graph/vertices/"
    assert EDGES_PATH == "s3a://lake/silver/graph/edges/"
    assert len(TRANSACTION_SCHEMA) == 10
    assert SILVER_SCHEMA.fieldNames() == TRANSACTION_SCHEMA.fieldNames() + ["amount_band"]
    assert VERTEX_SCHEMA.simpleString() == "struct<id:string,vid:bigint,vertex_type:string>"
    assert EDGE_SCHEMA.simpleString() == (
        "struct<src:string,dst:string,src_vid:bigint,dst_vid:bigint,relation:string,"
        "tx_count:bigint,total_mad:decimal(28,2),first_seen:timestamp,last_seen:timestamp>"
    )
    assert MONEY_FLOW_STATUS == "COMPLETED"


@pytest.mark.parametrize("name,count", [("transactions", 13), ("vertices", 26), ("edges", 21)])
def test_typed_json_lines(spark, name, count):
    schema = SCHEMAS[name]
    assert all(set(row) == set(schema.fieldNames()) for row in records(name))
    df = spark.read.schema(schema).option("mode", "FAILFAST").json(
        (ROOT / f"{name}.jsonl").as_uri()
    )
    assert df.dtypes == [(field.name, field.dataType.simpleString()) for field in schema]
    if name == "vertices":
        df = df.withColumn("calculated_vid", stable_vid(F.col("id")))
    rows = df.collect()
    assert len(rows) == count
    assert all(None not in row for row in rows)
    if name == "vertices":
        assert all(row.vid == row.calculated_vid for row in rows)


def test_reproducible_fixture(tmp_path):
    generate(tmp_path)
    for name in ["transactions.jsonl", "vertices.jsonl", "edges.jsonl", "expected_metrics.json"]:
        assert (tmp_path / name).read_text(encoding="utf-8") == (ROOT / name).read_text(encoding="utf-8")


def test_vertices_and_references():
    ids = {v["id"]: v["vid"] for v in VERTICES}
    observed = {e[k] for e in EVENTS for k in ("payer_wallet", "payee_id", "device_id")}
    assert set(ids) == observed
    assert len(ids) == len(set(ids.values())) == len(VERTICES) == EXPECTED["vertex_count"] == 26
    assert all(0 <= number < 2**60 for number in ids.values())
    assert Counter(v["vertex_type"] for v in VERTICES) == EXPECTED["vertex_types"]
    kinds = {"W": WALLET, "D": DEVICE, "M": MERCHANT}
    for v in VERTICES:
        assert v["vertex_type"] == kinds[v["id"][0]]
    for e in EDGES:
        assert ids[e["src"]] == e["src_vid"]
        assert ids[e["dst"]] == e["dst_vid"]


def test_aggregated_edges_and_status_rules():
    assert len(EVENTS) == EXPECTED["event_count"] == 13
    assert len({e["tx_id"] for e in EVENTS}) == EXPECTED["distinct_tx_ids"] == 12
    assert len({(e["tx_id"], e["status"]) for e in EVENTS}) == 13
    assert Counter(e["relation"] for e in EDGES) == EXPECTED["relation_types"]
    observed = defaultdict(list)
    for e in EVENTS:
        assert e["amount_band"] == ("micro" if e["amount_mad"] < 50 else "standard")
        payer = e["payer_wallet"]
        observed[payer, e["device_id"], USES_DEVICE].append((e["event_time"], 0))
        if e["status"] == "COMPLETED":
            relation = {"P2P": TRANSFERS_TO, "P2M": PAYS_MERCHANT}[e["type"]]
            observed[payer, e["payee_id"], relation].append((e["event_time"], e["amount_mad"]))
    keys = [tuple(e[k] for k in EDGE_KEY) for e in EDGES]
    assert set(keys) == set(observed)
    assert len(keys) == len(set(keys)) == EXPECTED["edge_count"] == 21
    for key, edge in zip(keys, EDGES):
        times, amounts = zip(*observed[key])
        assert (edge["tx_count"], edge["total_mad"]) == (len(times), sum(amounts))
        assert (edge["first_seen"], edge["last_seen"]) == (min(times), max(times))
    assert sum(e["total_mad"] for e in EDGES) == 945


def test_degrees():
    tables = {None: EXPECTED["degrees"], **EXPECTED["degrees_by_relation"]}
    assert set(tables) == {None, USES_DEVICE, TRANSFERS_TO, PAYS_MERCHANT}
    for relation, table in tables.items():
        links = [e for e in EDGES if relation is None or e["relation"] == relation]
        incoming = Counter(e["dst"] for e in links)
        outgoing = Counter(e["src"] for e in links)
        assert set(table) == {v["id"] for v in VERTICES}
        for key, counts in table.items():
            assert counts == {"in_degree": incoming[key], "out_degree": outgoing[key],
                              "degree": incoming[key] + outgoing[key]}


def test_shared_device():
    users = defaultdict(set)
    for edge in EDGES:
        if edge["relation"] == USES_DEVICE:
            users[edge["dst"]].add(edge["src"])
    expected = EXPECTED["shared_device"]
    shared = {d: sorted(wallets) for d, wallets in users.items() if len(wallets) > 1}
    assert shared == {expected["id"]: expected["wallets"]}
    wallets = shared["D-FRAUD-SHARED-000"]
    assert len(wallets) == expected["wallet_count"] == 3
    assert len(list(combinations(wallets, 2))) == expected["pair_count"] == 3


def test_three_wallet_cycle():
    pairs = {(e["src"], e["dst"]) for e in EDGES if e["relation"] == TRANSFERS_TO}
    cycles = sorted((a, b, c) for a, b in pairs for src, c in pairs
                    if b == src and (c, a) in pairs and a < b and a < c and b != c)
    assert cycles == [("W-88101", "W-88102", "W-88103")]
    assert [list(row) for row in cycles] == EXPECTED["cycles"]


def test_collector():
    money = [e for e in EDGES if e["relation"] == TRANSFERS_TO]
    counts = Counter(e["dst"] for e in money)
    assert {key for key, n in counts.items() if n > 1} == {"W-88999"}
    ref = EXPECTED["collector"]
    flows = [e for e in money if e["dst"] == ref["id"]]
    assert sorted(e["src"] for e in flows) == ref["payers"]
    assert len(flows) == ref["payer_count"] == 3
    total = sum(e["total_mad"] for e in flows)
    assert total == ref["total_mad"] == 45
    assert total / sum(e["tx_count"] for e in flows) == ref["average_mad"] == 15


def test_weak_components_including_isolated_merchant():
    neighbours = {v["id"]: set() for v in VERTICES}
    for e in EDGES:
        neighbours[e["src"]].add(e["dst"])
        neighbours[e["dst"]].add(e["src"])
    remaining = set(neighbours)
    actual = set()
    while remaining:
        todo = [remaining.pop()]
        group = set(todo)
        while todo:
            new = neighbours[todo.pop()] & remaining
            remaining -= new
            group.update(new)
            todo.extend(new)
        actual.add(frozenset(group))
    assert actual == {frozenset(c) for c in EXPECTED["connected_components"]}
    assert sorted(map(len, actual)) == [1, 2, 3, 6, 7, 7]
    assert frozenset(["M-005"]) in actual
