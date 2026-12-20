"""ST-27-03: recall, false positives and sensitivity, on built signals and on the fixture."""

import unittest
from collections import namedtuple
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession

from graph.graphframes.graph_contract import EDGE_SCHEMA, VERTEX_SCHEMA
from graph.graphframes.us27_detection import apply_rules, detector_outputs
from graph.graphframes.us27_evaluation import (
    GOVERNS, evaluate, format_evaluation, format_sensitivity, present_members, sensitivity,
)
from graph.graphframes.us27_rules import ANOMALY_TYPES, SENSITIVITY_GRID


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
Signal = namedtuple("Signal", "anomaly_type entity_id members")
TRUTH = {
    "shared_device": {"entity_id": "D-1", "members": ("W-1", "W-2", "W-3", "W-4")},
    "transfer_cycle": {"entity_id": "W-5", "members": ("W-5", "W-6", "W-7")},
    "collector": {"entity_id": "W-9", "members": ("W-10", "W-11")},
}
PRESENT = {"D-1", "W-1", "W-2", "W-3", "W-5", "W-6", "W-7", "W-9", "W-10", "W-11"}


class TestUS27EvaluationRules(unittest.TestCase):
    """Pure Python evaluation rules (no Spark)."""

    def by_type(self, signals):
        return {r["anomaly_type"]: r for r in evaluate(signals, PRESENT, TRUTH)}

    def test_perfect_detection(self):
        result = self.by_type([
            Signal("shared_device", "D-1", ["W-1", "W-2", "W-3"]),
            Signal("transfer_cycle", "W-5", ["W-5", "W-6", "W-7"]),
            Signal("collector", "W-9", ["W-10", "W-11"]),
        ])
        self.assertEqual(list(result), list(ANOMALY_TYPES))
        for row in result.values():
            self.assertTrue(row["entity_found"])
            self.assertEqual(row["member_recall"], 1.0)
            self.assertEqual(row["false_positives"], 0)
        # W-4 is not in the graph, so it is not expected.
        self.assertEqual(result["shared_device"]["expected_members"], 3)

    def test_partial_members_and_false_positives(self):
        result = self.by_type([
            Signal("shared_device", "D-1", ["W-1"]),
            Signal("transfer_cycle", "W-5", ["W-5", "W-6", "W-7"]),
            Signal("transfer_cycle", "W-20", ["W-20", "W-21", "W-22"]),
        ])
        self.assertAlmostEqual(result["shared_device"]["member_recall"], 1 / 3)
        self.assertEqual(result["transfer_cycle"]["false_positives"], 1)
        self.assertEqual(result["transfer_cycle"]["false_positive_entities"], ["W-20"])
        self.assertFalse(result["collector"]["entity_found"])
        self.assertEqual(result["collector"]["member_recall"], 0.0)
        text = format_evaluation(list(result.values()))
        self.assertIn("W-20", text)
        self.assertIn("NO", text)

    def test_wrong_type_is_not_a_match(self):
        result = self.by_type([Signal("collector", "D-1", ["W-1", "W-2", "W-3"])])
        self.assertFalse(result["shared_device"]["entity_found"])
        self.assertEqual(result["collector"]["false_positives"], 1)

    def test_every_grid_threshold_governs_a_scenario(self):
        self.assertEqual(set(GOVERNS), set(SENSITIVITY_GRID))
        self.assertTrue(set(GOVERNS.values()) <= set(ANOMALY_TYPES))


class TestUS27EvaluationOnFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US27-Evaluation")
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
            return cls.spark.read.schema(schema).option("mode", "FAILFAST").json(path)

        vertices = read("vertices", VERTEX_SCHEMA)
        cls.outputs = detector_outputs(GraphFrame(vertices, read("edges", EDGE_SCHEMA)), cache=True)
        cls.present = present_members(vertices)

    def test_present_members_of_the_fixture(self):
        # entity + reduced members: device 1+3, cycle 3 (entity is a member), collector 1+3
        self.assertEqual(len(self.present), 11)
        self.assertIn("D-FRAUD-SHARED-000", self.present)

    def test_default_rules_recall_all_with_no_false_positive(self):
        results = evaluate(apply_rules(*self.outputs).collect(), self.present)
        for row in results:
            with self.subTest(scenario=row["anomaly_type"]):
                self.assertTrue(row["entity_found"])
                self.assertEqual(row["member_recall"], 1.0)
                self.assertEqual(row["false_positives"], 0)
                self.assertEqual(row["expected_members"], 3)

    def test_sensitivity_curve_on_the_fixture(self):
        curve = sensitivity(self.outputs, self.present)
        self.assertEqual(len(curve), sum(len(v) for v in SENSITIVITY_GRID.values()))
        self.assertEqual(sum(r["is_default"] for r in curve), len(SENSITIVITY_GRID))
        found = {(r["threshold"], r["value"]): r["entity_found"] for r in curve}
        # The fixture holds 3 wallets, 3 payers at 15 MAD, a cycle edge with 1 transfer.
        self.assertTrue(found[("min_wallets_per_device", 3.0)])
        self.assertFalse(found[("min_wallets_per_device", 5.0)])
        self.assertFalse(found[("min_distinct_payers", 5.0)])
        self.assertTrue(found[("max_avg_amount_mad", 30.0)])
        self.assertTrue(found[("min_cycle_transfers", 1.0)])
        self.assertFalse(found[("min_cycle_transfers", 2.0)])
        self.assertTrue(all(r["false_positives"] == 0 for r in curve))
        self.assertIn("* default value", format_sensitivity(curve))


if __name__ == "__main__":
    unittest.main()
