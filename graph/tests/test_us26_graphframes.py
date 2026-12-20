"""ST-26-02: GraphFrames metrics and timing export, on the US-23 JSONL fixture."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

from graph.graphframes.graph_contract import EDGE_SCHEMA, VERTEX_SCHEMA
from graph.graphframes.us26_graphframes import (
    RESULT_SCHEMAS, TIMING_SCHEMA, components_frame, configure_checkpoint, degrees_frame,
    measure, normalise_components, pagerank_frame, result_frame, timing_frame,
)
from graph.graphframes.us26_subgraph import ALGORITHMS, RESULT_COLUMNS


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
EXPECTED = json.loads((FIXTURE / "expected_metrics.json").read_text(encoding="utf-8"))
# GraphX value on the same fixture with tol=1e-4 (docs/epics/epic-06/us-25-graphx.md).
GRAPHX_TOP_SCORE = 1.588654


class TestUS26GraphFrames(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US26-GraphFrames")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        checkpoints = tempfile.TemporaryDirectory(prefix="us26-checkpoints-")
        cls.addClassCleanup(checkpoints.cleanup)
        configure_checkpoint(cls.spark, Path(checkpoints.name).as_uri())

        def read(name, schema):
            path = (FIXTURE / f"{name}.jsonl").as_uri()
            frame = cls.spark.read.schema(schema).option("mode", "FAILFAST").json(path).cache()
            cls.addClassCleanup(frame.unpersist)
            return frame

        cls.vertices = read("vertices", VERTEX_SCHEMA)
        cls.graph = GraphFrame(cls.vertices, read("edges", EDGE_SCHEMA))
        cls.vids = {r.id: r.vid for r in cls.vertices.collect()}

    def test_degrees_match_the_us23_reference(self):
        frame = degrees_frame(self.graph)
        self.assertEqual(frame.dtypes, [(f.name, f.dataType.simpleString())
                                        for f in RESULT_SCHEMAS["degrees"]])
        actual = {
            r.id: {"in_degree": r.in_degree, "out_degree": r.out_degree, "degree": r.degree}
            for r in frame.collect()
        }
        self.assertEqual(actual, EXPECTED["degrees"])

    def test_components_match_the_reference_partition(self):
        rows = components_frame(self.graph).collect()
        groups = {}
        for row in rows:
            groups.setdefault(row.component_id, set()).add(row.id)
        expected = {frozenset(group) for group in EXPECTED["connected_components"]}
        self.assertEqual({frozenset(group) for group in groups.values()}, expected)
        for component_id, members in groups.items():
            self.assertEqual(component_id, min(self.vids[m] for m in members))
        self.assertTrue(all(r.component_size == len(groups[r.component_id]) for r in rows))
        self.assertEqual(sorted(map(len, groups.values()), reverse=True), [7, 7, 6, 3, 2, 1])

    def test_components_require_a_checkpoint_directory(self):
        sc = self.spark.sparkContext
        with mock.patch.object(type(sc), "getCheckpointDir", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "configure_checkpoint"):
                components_frame(self.graph)

    def test_normalisation_uses_the_smallest_vid(self):
        labelled = self.spark.createDataFrame(
            [("A", 30, "wallet", 99), ("B", 10, "device", 99), ("C", 20, "wallet", 7)],
            "id STRING, vid BIGINT, vertex_type STRING, component BIGINT",
        )
        rows = {r.id: (r.component_id, r.component_size)
                for r in normalise_components(labelled).collect()}
        self.assertEqual(rows, {"A": (10, 2), "B": (10, 2), "C": (20, 1)})

    def test_pagerank_matches_graphx_on_the_fixture(self):
        rows = pagerank_frame(self.graph).orderBy(F.desc("pagerank"), "id").collect()
        self.assertEqual(len(rows), EXPECTED["vertex_count"])
        self.assertEqual({rows[0].id, rows[1].id}, {"D-FRAUD-SHARED-000", "W-88999"})
        self.assertAlmostEqual(rows[0].pagerank, GRAPHX_TOP_SCORE, places=5)
        self.assertAlmostEqual(sum(r.pagerank for r in rows), len(rows), places=6)
        with self.assertRaises(ValueError):
            pagerank_frame(self.graph, tol=0.2)

    def test_measure_follows_the_protocol_and_exports(self):
        results = [measure(self.graph, a, warmup=0, repetitions=2) for a in ALGORITHMS]
        for algorithm, result in zip(ALGORITHMS, results):
            self.assertEqual(len(result.timings), 2)
            self.assertTrue(all(t > 0 for t in result.timings))
            frame = result_frame(self.spark, algorithm, result.result)
            self.assertEqual(tuple(frame.columns), RESULT_COLUMNS[algorithm])
            self.assertEqual(frame.count(), EXPECTED["vertex_count"])
        timing = timing_frame(self.spark, results, 26, 21)
        self.assertEqual(timing.schema, TIMING_SCHEMA)
        rows = timing.collect()
        self.assertEqual(len(rows), 2 * len(ALGORITHMS))
        self.assertEqual({r.algorithm for r in rows}, set(ALGORITHMS))
        self.assertEqual({r.engine for r in rows}, {"graphframes"})
        self.assertEqual({r.repetition for r in rows}, {1, 2})


if __name__ == "__main__":
    unittest.main()
