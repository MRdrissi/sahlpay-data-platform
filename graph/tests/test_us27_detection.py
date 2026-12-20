"""ST-27-02: detect the three injected scenarios on the US-23 fixture with GraphFrames."""

import unittest
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession

from graph.graphframes.graph_contract import EDGE_SCHEMA, VERTEX_SCHEMA
from graph.graphframes.us27_detection import SIGNAL_COLUMNS, SIGNAL_SCHEMA, detect_anomalies
from graph.graphframes.us27_rules import (
    COLLECTOR, DEFAULT_RULES, SHARED_DEVICE, TRANSFER_CYCLE,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
NOISE = {"W-50001", "W-50002", "D-50001", "D-50002", "M-004", "M-005"}
EXPECTED = {
    SHARED_DEVICE: ("D-FRAUD-SHARED-000", ["W-88001", "W-88002", "W-88003"]),
    COLLECTOR: ("W-88999", ["W-88200", "W-88201", "W-88202"]),
    TRANSFER_CYCLE: ("W-88101", ["W-88101", "W-88102", "W-88103"]),
}


class TestUS27Detection(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US27-Detection")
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
        cls.default_rows = detect_anomalies(cls.graph).collect()

    def signals(self, **changes):
        rules = DEFAULT_RULES.with_overrides(**changes)
        return {r.anomaly_type: (r.entity_id, r.members) for r in detect_anomalies(self.graph, rules).collect()}

    def test_schema(self):
        frame = detect_anomalies(self.graph)
        self.assertEqual(frame.columns, SIGNAL_COLUMNS)
        self.assertEqual(frame.dtypes, [(f.name, f.dataType.simpleString()) for f in SIGNAL_SCHEMA])

    def test_default_rules_find_exactly_the_three_scenarios(self):
        found = {r.anomaly_type: (r.entity_id, r.members) for r in self.default_rows}
        self.assertEqual(len(self.default_rows), 3)
        self.assertEqual(found, EXPECTED)

    def test_no_noise_vertex_is_signalled(self):
        involved = {r.entity_id for r in self.default_rows}
        involved |= {m for r in self.default_rows for m in r.members}
        self.assertFalse(involved & NOISE)

    def test_scores_and_evidence(self):
        for row in self.default_rows:
            self.assertGreaterEqual(row.score, 1.0)
            self.assertIn("threshold", row.evidence)
        collector = next(r for r in self.default_rows if r.anomaly_type == COLLECTOR)
        self.assertIn("3 distinct payers", collector.evidence)
        self.assertIn("avg 15.00 MAD", collector.evidence)

    def test_each_threshold_removes_only_its_scenario(self):
        cases = {
            "min_wallets_per_device": (4, SHARED_DEVICE),
            "min_distinct_payers": (4, COLLECTOR),
            "max_avg_amount_mad": (10.0, COLLECTOR),
            "min_cycle_transfers": (2, TRANSFER_CYCLE),
        }
        for name, (value, removed) in cases.items():
            with self.subTest(threshold=name, value=value):
                expected = {k: v for k, v in EXPECTED.items() if k != removed}
                self.assertEqual(self.signals(**{name: value}), expected)

    def test_lower_thresholds_keep_the_scenarios(self):
        self.assertEqual(self.signals(min_wallets_per_device=2, min_distinct_payers=2), EXPECTED)


if __name__ == "__main__":
    unittest.main()
