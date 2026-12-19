"""ST-26-01: deterministic common subgraph, checked on the US-23 JSONL fixture."""

import unittest
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from graph.graphframes.graph_contract import EDGE_SCHEMA, TRANSFERS_TO, VERTEX_SCHEMA
from graph.graphframes.us26_subgraph import (
    BENCHMARK_RESOURCES, EDGE_COLUMNS, REPETITIONS, SEED_IDS, VERTEX_COLUMNS, WARMUP_RUNS,
    extract_subgraph, fingerprint, fingerprint_line, neighbourhood,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
ISOLATED = "M-005"
# Default rule on the fixture: the noise wallets W-50001/W-50002, their devices,
# M-004 and the isolated M-005 are neither within 2 hops nor sampled.
EXCLUDED = {"W-50001", "W-50002", "D-50001", "D-50002", "M-004", ISOLATED}
CYCLE = {("W-88101", "W-88102"), ("W-88102", "W-88103"), ("W-88103", "W-88101")}


class TestUS26Subgraph(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US26-Subgraph")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        def read(name, schema):
            path = (FIXTURE / f"{name}.jsonl").as_uri()
            frame = cls.spark.read.schema(schema).option("mode", "FAILFAST").json(path).cache()
            cls.addClassCleanup(frame.unpersist)
            return frame

        cls.vertices = read("vertices", VERTEX_SCHEMA)
        cls.edges = read("edges", EDGE_SCHEMA)
        cls.all_ids = {r.id for r in cls.vertices.collect()}

    def ids(self, frame):
        return {r.id for r in frame.select("id").collect()}

    def test_default_rule_on_fixture(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges)
        self.assertEqual(self.ids(vertices), self.all_ids - EXCLUDED)
        self.assertEqual(vertices.count(), 20)
        self.assertEqual(edges.count(), 18)
        self.assertTrue(set(SEED_IDS) <= self.ids(vertices))

    def test_keeps_the_us23_contract(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges)
        self.assertEqual(vertices.columns, VERTEX_COLUMNS)
        self.assertEqual(edges.columns, EDGE_COLUMNS)
        self.assertEqual(vertices.schema, self.vertices.schema)
        self.assertEqual(edges.schema, self.edges.schema)

    def test_subgraph_is_induced(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges)
        kept = self.ids(vertices)
        rows = edges.collect()
        self.assertTrue(all(r.src in kept and r.dst in kept for r in rows))
        # Every original edge between two kept vertices is present, unchanged.
        expected = self.edges.filter(F.col("src").isin(list(kept)) & F.col("dst").isin(list(kept)))
        self.assertTrue(expected.exceptAll(edges).isEmpty())
        self.assertTrue(edges.exceptAll(expected).isEmpty())

    def test_zero_hops_keeps_only_the_seeds(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges, hops=0, sample_modulo=10**12)
        self.assertEqual(self.ids(vertices), set(SEED_IDS))
        self.assertEqual({(r.src, r.dst) for r in edges.collect()}, CYCLE)
        self.assertEqual({r.relation for r in edges.collect()}, {TRANSFERS_TO})

    def test_sampling_every_wallet_keeps_all_connected_vertices(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges, sample_modulo=1)
        self.assertEqual(self.ids(vertices), self.all_ids - {ISOLATED})
        self.assertEqual(edges.count(), 21)

    def test_neighbourhood_ignores_direction(self):
        start = self.spark.createDataFrame([("D-FRAUD-SHARED-000",)], "id STRING")
        one_hop = self.ids(neighbourhood(self.edges, start, 1))
        self.assertEqual(one_hop, {"D-FRAUD-SHARED-000", "W-88001", "W-88002", "W-88003"})

    def test_invalid_arguments_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "W-00000"):
            extract_subgraph(self.vertices, self.edges, seed_ids=("W-88101", "W-00000"))
        with self.assertRaises(ValueError):
            extract_subgraph(self.vertices, self.edges, sample_modulo=0)
        with self.assertRaises(ValueError):
            extract_subgraph(self.vertices, self.edges, hops=-1)

    def test_fingerprint_is_deterministic_and_order_independent(self):
        first = fingerprint(*extract_subgraph(self.vertices, self.edges))
        shuffled_vertices = self.vertices.orderBy(F.col("id").desc()).repartition(3)
        shuffled_edges = self.edges.orderBy(F.col("dst").desc()).repartition(3)
        second = fingerprint(*extract_subgraph(shuffled_vertices, shuffled_edges))
        self.assertEqual(first, second)
        self.assertEqual((first["vertices"], first["edges"]), (20, 18))
        self.assertRegex(first["vertex_sha"], "^[0-9a-f]{64}$")
        line = fingerprint_line(first)
        self.assertTrue(line.startswith("US-26 FINGERPRINT vertices=20 edges=18 vertex_sha="))

    def test_fingerprint_detects_a_missing_edge(self):
        vertices, edges = extract_subgraph(self.vertices, self.edges)
        reduced = edges.filter(~((F.col("src") == "W-88101") & (F.col("dst") == "W-88102")))
        full, cut = fingerprint(vertices, edges), fingerprint(vertices, reduced)
        self.assertEqual(full["vertex_sha"], cut["vertex_sha"])
        self.assertNotEqual(full["edge_sha"], cut["edge_sha"])

    def test_measurement_protocol_reuses_us13(self):
        self.assertEqual((WARMUP_RUNS, REPETITIONS), (1, 5))
        self.assertEqual(BENCHMARK_RESOURCES["spark.cores.max"], "4")
        self.assertEqual(BENCHMARK_RESOURCES["spark.executor.memory"], "1g")


if __name__ == "__main__":
    unittest.main()
