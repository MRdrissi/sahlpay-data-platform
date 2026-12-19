"""ST-24-02: real GraphFrames motif checks using the US-23 fixture."""

import json
import unittest
from itertools import combinations
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

from graph.graphframes.graph_contract import EDGE_SCHEMA, USES_DEVICE, VERTEX_SCHEMA
from graph.graphframes.us24_shared_devices import (
    find_shared_device_pairs,
    summarize_shared_devices,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
REF = json.loads((FIXTURE / "expected_metrics.json").read_text(encoding="utf-8"))["shared_device"]


class TestUS24SharedDevices(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US24-SharedDevices")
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

        cls.graph = GraphFrame(read("vertices", VERTEX_SCHEMA), read("edges", EDGE_SCHEMA))
        cls.pairs = find_shared_device_pairs(cls.graph).cache()
        cls.addClassCleanup(cls.pairs.unpersist)

    def test_exact_pairs_without_self_matches_or_mirrors(self):
        actual = [tuple(row) for row in self.pairs.collect()]
        expected = [(REF["id"], a, b) for a, b in combinations(sorted(REF["wallets"]), 2)]
        self.assertCountEqual(actual, expected)
        self.assertTrue(all(a < b for _, a, b in actual))

    def test_fixture_summary(self):
        rows = summarize_shared_devices(self.pairs).collect()
        self.assertEqual(len(rows), 1)
        device = rows[0]
        self.assertEqual(device.device_id, REF["id"])
        self.assertEqual(device.wallets, sorted(REF["wallets"]))
        self.assertEqual(device.wallet_count, REF["wallet_count"])
        self.assertEqual(device.pair_count, REF["pair_count"])
        print(f"\nShared device {device.device_id} | wallets={device.wallet_count}"
              f" | pairs={device.pair_count}")

    def test_duplicate_usage_edges_do_not_multiply_matches(self):
        edges = self.graph.edges
        doubled = edges.unionByName(edges.filter(F.col("relation") == USES_DEVICE))
        pairs = find_shared_device_pairs(GraphFrame(self.graph.vertices, doubled))
        self.assertCountEqual(pairs.collect(), self.pairs.collect())

    def test_same_wallet_pair_can_share_two_devices(self):
        # Both wallets already use the shared device. Add a second device
        # from the fixture, keeping the original wallet pair on each device.
        usage = self.graph.edges.filter(F.col("dst") == REF["id"]).select("src", "dst", "relation")
        extra = (
            usage.filter(F.col("src").isin(REF["wallets"][:2]))
            .withColumn("dst", F.lit("D-50001"))
        )
        graph = GraphFrame(self.graph.vertices, usage.unionByName(extra))
        devices = summarize_shared_devices(find_shared_device_pairs(graph)).collect()
        self.assertEqual(
            [(d.device_id, d.wallet_count, d.pair_count) for d in devices],
            [(REF["id"], 3, 3), ("D-50001", 2, 1)],
        )
        self.assertEqual(devices[1].wallets, sorted(REF["wallets"][:2]))

    def test_single_wallet_repeated_usage_is_not_sharing(self):
        graph = self.graph.filterEdges(F.col("dst") == "D-50001")
        self.assertEqual(graph.edges.first().tx_count, 2)
        self.assertTrue(find_shared_device_pairs(graph).isEmpty())

    def test_relation_and_vertex_types_are_enforced(self):
        # Keep the device but change the relation. Also mislabel incoming
        # transfers to W-88999 as usage: that recipient is still a wallet.
        edges = self.graph.edges.withColumn(
            "relation",
            F.when(F.col("dst") == REF["id"], "PAYS_MERCHANT")
            .when(F.col("dst") == "W-88999", USES_DEVICE)
            .otherwise(F.col("relation")),
        )
        graph = GraphFrame(self.graph.vertices, edges)
        self.assertTrue(find_shared_device_pairs(graph).isEmpty())

    def test_empty_edges(self):
        graph = GraphFrame(self.graph.vertices, self.graph.edges.limit(0))
        pairs = find_shared_device_pairs(graph)
        self.assertTrue(summarize_shared_devices(pairs).isEmpty())


if __name__ == "__main__":
    unittest.main(verbosity=2)
