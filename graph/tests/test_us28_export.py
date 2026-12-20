"""ST-28-02. Local fixtures only. No Docker, GraphFrames JAR or MinIO required."""

import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import Row, SparkSession, functions as F

from graph.graphframes.graph_analysis_contract import GRAPH_ANALYSIS_SCHEMA, read_graph_analysis
from graph.graphframes.graph_contract import EDGE_SCHEMA, TRANSFERS_TO
from graph.graphframes.run_us28_export import build_snapshot, resolve_edges, run, snapshot_rows
from graph.graphframes.us27_rules import ANOMALY_TYPES, TRANSFER_CYCLE


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
COUNTS = {name: 1 for name in ANOMALY_TYPES}


class TestDirectedCycle(unittest.TestCase):
    def setUp(self):
        self.signal = Row(anomaly_type=TRANSFER_CYCLE, entity_id="W-13087",
                          members=["W-13087", "W-16501", "W-18138"])
        self.route = ["W-13087", "W-18138", "W-16501", "W-13087"]
        self.index = {(a, b, TRANSFERS_TO): (a, b) for a, b in zip(self.route, self.route[1:])}

    def test_direction_is_not_sorted_member_order(self):
        edges = resolve_edges(self.signal, self.index)
        self.assertEqual(edges, list(zip(self.route, self.route[1:])))

    def test_missing_and_ambiguous_triangles_fail(self):
        with self.assertRaisesRegex(ValueError, "cycle"):
            resolve_edges(self.signal, {})
        both = dict(self.index)
        both.update({(b, a, rel): (b, a) for a, b, rel in self.index})
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            resolve_edges(self.signal, both)


class TestExport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("US28-Export-Tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.fixture = (cls.spark.read.schema(GRAPH_ANALYSIS_SCHEMA)
                       .option("multiLine", True).option("mode", "FAILFAST")
                       .json((FIXTURES / "us28/graph_analysis.json").as_uri()))
        cls.signals = cls.fixture.select("anomaly_type", "entity_id", "members", "score")
        cls.edges = (cls.spark.read.schema(EDGE_SCHEMA).option("mode", "FAILFAST")
                     .json((FIXTURES / "us23/edges.jsonl").as_uri()))

    def test_enrichment_matches_every_fixture_field(self):
        instant = datetime(2026, 11, 8, tzinfo=timezone.utc)
        output = build_snapshot(self.signals, self.edges.orderBy(F.desc("src")), instant, COUNTS)
        self.assertEqual(snapshot_rows(output, 3), snapshot_rows(self.fixture, 3))

    def test_wrong_counts_and_incomplete_graph_are_rejected(self):
        instant = datetime.now(timezone.utc)
        with self.assertRaisesRegex(ValueError, "count mismatch"):
            build_snapshot(self.signals.limit(2), self.edges, instant, COUNTS)
        with self.assertRaisesRegex(ValueError, "members"):
            build_snapshot(self.signals, self.edges.filter("src != 'W-88200'"), instant, COUNTS)

    def test_two_independent_writes_and_protected_replay(self):
        with TemporaryDirectory() as folder:
            path = Path(folder, "analysis")
            uri = path.as_uri()
            options = dict(sources=(self.signals, self.edges), expected=COUNTS)
            run(self.spark, "check", uri, **options)
            self.assertFalse(path.exists())
            run(self.spark, "publish", uri, **options)
            first = snapshot_rows(read_graph_analysis(self.spark, uri), 3)
            files = set(path.rglob("*.parquet"))
            with self.assertRaises(FileExistsError):
                run(self.spark, "publish", uri, **options)
            run(self.spark, "replay", uri, **options)
            self.assertTrue(files.isdisjoint(path.rglob("*.parquet")))
            self.assertEqual(first, snapshot_rows(read_graph_analysis(self.spark, uri), 3))
            changed = self.signals.withColumn("score", F.col("score") + 1)
            with self.assertRaisesRegex(ValueError, "before overwrite"):
                run(self.spark, "replay", uri, sources=(changed, self.edges), expected=COUNTS)
            self.assertEqual(first, snapshot_rows(read_graph_analysis(self.spark, uri), 3))


if __name__ == "__main__":
    unittest.main(verbosity=2)
