"""ST-24-03: verify directed transfer cycles with GraphFrames and US-23 data."""

import json
import unittest
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

from graph.graphframes.graph_contract import (
    EDGE_SCHEMA, PAYS_MERCHANT, TRANSFERS_TO, USES_DEVICE, VERTEX_SCHEMA,
)
from graph.graphframes.us24_cycles import find_transfer_cycles


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
EXPECTED = json.loads((FIXTURE / "expected_metrics.json").read_text(encoding="utf-8"))
A, B, C = EXPECTED["cycles"][0]
D = "W-88999"


class TestUS24Cycles(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US24-Cycles")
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

    def cycles(self, edges):
        result = find_transfer_cycles(GraphFrame(self.vertices, edges))
        self.assertEqual(result.columns, ["wallet_a", "wallet_b", "wallet_c"])
        # A list preserves duplicates, so an unnormalized rotation fails.
        return sorted(tuple(row) for row in result.collect())

    def links(self, *pairs):
        return self.spark.createDataFrame(
            [(src, dst, TRANSFERS_TO) for src, dst in pairs],
            "src STRING, dst STRING, relation STRING",
        )

    def test_fixture_cycle_once(self):
        rows = self.cycles(self.edges)
        self.assertEqual(rows, [tuple(cycle) for cycle in EXPECTED["cycles"]])
        self.assertEqual(len(rows), 1)
        print("\nTransfer cycle:", " -> ".join((*rows[0], rows[0][0])), "| cycles=1")

    def test_fixture_noise_without_closing_transfer(self):
        closing = (F.col("src") == C) & (F.col("dst") == A)
        self.assertEqual(self.cycles(self.edges.filter(~closing)), [])

    def test_duplicates_and_input_order_do_not_create_rotations(self):
        doubled = self.edges.unionByName(self.edges).repartition(3).sortWithinPartitions("dst")
        self.assertEqual(self.cycles(doubled), [(A, B, C)])

    def test_opposite_directions_are_distinct(self):
        links = self.links((A, B), (B, C), (C, A), (A, C), (C, B), (B, A))
        self.assertEqual(self.cycles(links), [(A, B, C), (A, C, B)])

    def test_self_loops_and_two_wallet_return_are_excluded(self):
        links = self.links((A, A), (A, B), (B, A), (B, B))
        self.assertEqual(self.cycles(links), [])

    def test_non_transfer_edges_cannot_close_a_cycle(self):
        path = self.links((A, B), (B, C))
        other = self.spark.createDataFrame(
            [(C, A, USES_DEVICE), (C, A, PAYS_MERCHANT)], path.schema
        )
        self.assertEqual(self.cycles(path.unionByName(other)), [])

    def test_only_wallet_vertices_participate(self):
        links = self.links((A, B), (B, "M-001"), ("M-001", A),
                           (B, "D-50001"), ("D-50001", A))
        self.assertEqual(self.cycles(links), [])

    def test_shared_edge_does_not_merge_two_cycles(self):
        links = self.links((A, B), (B, C), (C, A), (B, D), (D, A))
        self.assertEqual(self.cycles(links), [(A, B, C), (A, B, D)])

    def test_empty_graph(self):
        self.assertEqual(self.cycles(self.edges.limit(0)), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
