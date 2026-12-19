"""ST-24-01: run against real GraphFrames on the US-23 JSONL fixture."""

import json
import unittest
from decimal import Decimal
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

from graph.graphframes.graph_contract import (
    EDGE_SCHEMA, RELATION_TYPES, TRANSFERS_TO, VERTEX_SCHEMA,
)
from graph.graphframes.us24_degrees import (
    DEGREE_COLUMNS, compute_degrees, rank_collectors, rank_vertices,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
EXPECTED = json.loads((FIXTURE / "expected_metrics.json").read_text(encoding="utf-8"))


class TestUS24Degrees(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US24-Degrees")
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

    def assert_degrees(self, rows, reference):
        self.assertEqual(len(rows), EXPECTED["vertex_count"])
        actual = {
            row.id: {metric: row[metric] for metric in DEGREE_COLUMNS}
            for row in rows
        }
        self.assertEqual(actual, reference)

    def test_global_degrees_including_isolated_vertices(self):
        rows = compute_degrees(self.graph).collect()
        self.assert_degrees(rows, EXPECTED["degrees"])
        self.assertEqual(sum(r.degree for r in rows), 2 * EXPECTED["edge_count"])
        self.assertEqual(next(r.degree for r in rows if r.id == "M-005"), 0)

    def test_all_degrees_for_each_relation(self):
        for relation in RELATION_TYPES:
            with self.subTest(relation=relation):
                rows = compute_degrees(self.graph, relation).collect()
                self.assert_degrees(rows, EXPECTED["degrees_by_relation"][relation])
                n = EXPECTED["relation_types"][relation]
                self.assertEqual(sum(r.in_degree for r in rows), n)
                self.assertEqual(sum(r.out_degree for r in rows), n)

    def test_rankings_break_ties_by_id(self):
        degrees = compute_degrees(self.graph, TRANSFERS_TO).cache()
        self.addCleanup(degrees.unpersist)
        reference = EXPECTED["degrees_by_relation"][TRANSFERS_TO]
        for metric in DEGREE_COLUMNS:
            with self.subTest(metric=metric):
                rows = rank_vertices(degrees, metric).select("id").collect()
                ordered = sorted(reference, key=lambda key: (-reference[key][metric], key))
                self.assertEqual([r.id for r in rows], ordered)

    def test_collector_ranks_first(self):
        rows = rank_collectors(self.graph).collect()
        self.assertEqual([r.id for r in rows], ["W-88999", "W-88101", "W-88102", "W-88103"])
        first = rows[0]
        ref = EXPECTED["collector"]
        self.assertEqual(first.id, ref["id"])
        self.assertEqual(first.in_degree, ref["payer_count"])
        self.assertEqual(first.tx_count, 3)
        self.assertEqual(first.total_mad, Decimal(ref["total_mad"]))
        self.assertEqual(first.average_mad, Decimal(ref["average_mad"]))
        print(f"\nCollector {first.id} | payers={first.in_degree} | transfers={first.tx_count}"
              f" | total={first.total_mad} MAD | mean={first.average_mad} MAD")

    def test_repeated_transfers_count_as_one_incoming_edge(self):
        row = rank_collectors(self.graph).filter(F.col("id") == "W-88102").first()
        self.assertEqual((row.in_degree, row.tx_count), (1, 2))
        self.assertEqual(row.average_mad, Decimal("120.00"))

    def test_average_is_weighted_by_the_number_of_transfers(self):
        # Add 10.01 MAD to the existing 10.00 MAD edge (two transfers).
        repeated = (F.col("src") == "W-88200") & (F.col("dst") == "W-88999")
        edges = (
            self.graph.edges
            .withColumn("tx_count", F.col("tx_count") + F.when(repeated, 1).otherwise(0))
            .withColumn("total_mad", F.when(repeated, F.lit(Decimal("20.01")))
                        .otherwise(F.col("total_mad")))
        )
        first = rank_collectors(GraphFrame(self.graph.vertices, edges)).first()
        self.assertEqual((first.in_degree, first.tx_count), (3, 4))
        self.assertEqual(first.total_mad, Decimal("55.01"))
        self.assertEqual(first.average_mad, Decimal("13.75"))

    def test_graph_without_edges(self):
        empty = GraphFrame(self.graph.vertices, self.graph.edges.limit(0))
        rows = compute_degrees(empty).collect()
        self.assertEqual(len(rows), EXPECTED["vertex_count"])
        self.assertTrue(all(r.in_degree == r.out_degree == r.degree == 0 for r in rows))
        self.assertTrue(rank_collectors(empty).isEmpty())

    def test_invalid_relation_and_metric(self):
        with self.assertRaisesRegex(ValueError, "Unknown relation"):
            compute_degrees(self.graph, "TYPO")
        with self.assertRaisesRegex(ValueError, "Unknown metric"):
            rank_vertices(self.graph.vertices, "amount_mad")


if __name__ == "__main__":
    unittest.main(verbosity=2)
