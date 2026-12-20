"""ST-26-04: equivalence rules and timing summary, on small known DataFrames."""

import unittest

from pyspark.sql import SparkSession

from graph.graphframes.us26_compare import (
    PAGERANK_MAX_DIFF, compare_all, compare_exact, compare_pagerank, format_summary,
    timing_summary,
)


KEYS = "id STRING, vid BIGINT, vertex_type STRING"
DEGREES = [("W-1", 1, "wallet", 0, 2, 2), ("D-1", 2, "device", 1, 0, 1),
           ("M-1", 3, "merchant", 1, 0, 1), ("M-9", 9, "merchant", 0, 0, 0)]
COMPONENTS = [("W-1", 1, "wallet", 1, 3), ("D-1", 2, "device", 1, 3),
              ("M-1", 3, "merchant", 1, 3), ("M-9", 9, "merchant", 9, 1)]
PAGERANK = [("W-1", 1, "wallet", 0.15), ("D-1", 2, "device", 1.5),
            ("M-1", 3, "merchant", 2.2), ("M-9", 9, "merchant", 0.15)]


class TestUS26Compare(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("SahlPay-US26-Compare")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def frame(self, rows, extra):
        return self.spark.createDataFrame(rows, f"{KEYS}, {extra}")

    def degrees(self, rows=DEGREES):
        return self.frame(rows, "in_degree BIGINT, out_degree BIGINT, degree BIGINT")

    def components(self, rows=COMPONENTS):
        return self.frame(rows, "component_id BIGINT, component_size BIGINT")

    def pagerank(self, rows=PAGERANK):
        return self.frame(rows, "pagerank DOUBLE")

    def test_identical_exports_pass(self):
        exports = {
            engine: {"degrees": self.degrees(), "components": self.components(),
                     "pagerank": self.pagerank()}
            for engine in ("graphframes", "graphx")
        }
        checks = compare_all(exports)
        self.assertEqual([c.algorithm for c in checks], ["degrees", "components", "pagerank"])
        self.assertTrue(all(c.ok and c.vertices == 4 for c in checks))
        self.assertIn("2 components", checks[1].detail)

    def test_one_different_degree_is_detected(self):
        changed = [DEGREES[0][:5] + (3,)] + DEGREES[1:]
        check = compare_exact("degrees", self.degrees(), self.degrees(changed))
        self.assertEqual(check.mismatches, 1)
        self.assertFalse(check.ok)

    def test_a_missing_vertex_is_detected(self):
        check = compare_exact("degrees", self.degrees(), self.degrees(DEGREES[:-1]))
        self.assertEqual((check.vertices, check.mismatches), (4, 1))

    def test_a_different_partition_is_detected(self):
        # M-1 moved into its own component: same labels elsewhere, different partition.
        split = COMPONENTS[:2] + [("M-1", 3, "merchant", 3, 1)] + COMPONENTS[3:]
        check = compare_exact("components", self.components(), self.components(split))
        self.assertFalse(check.ok)
        self.assertIn("differ", check.detail)

    def test_pagerank_tolerance(self):
        close = [r[:3] + (r[3] + PAGERANK_MAX_DIFF / 10,) for r in PAGERANK]
        self.assertTrue(compare_pagerank(self.pagerank(), self.pagerank(close)).ok)
        far = [r[:3] + (r[3] + 10 * PAGERANK_MAX_DIFF,) if r[0] == "M-1" else r for r in PAGERANK]
        check = compare_pagerank(self.pagerank(), self.pagerank(far))
        self.assertEqual(check.mismatches, 1)

    def test_pagerank_ranking_must_match(self):
        swapped = [("W-1", 1, "wallet", 0.15), ("D-1", 2, "device", 2.2),
                   ("M-1", 3, "merchant", 1.5), ("M-9", 9, "merchant", 0.15)]
        check = compare_pagerank(self.pagerank(), self.pagerank(swapped), max_diff=1.0)
        self.assertFalse(check.ok)
        self.assertIn("DIFFERENT", check.detail)

    def test_timing_summary_uses_medians(self):
        rows = [(engine, algorithm, i, seconds, 4, 3, "app")
                for engine, factor in (("graphframes", 3.0), ("graphx", 1.0))
                for algorithm in ("degrees", "components", "pagerank")
                for i, seconds in enumerate([factor, 2 * factor, 100 * factor], start=1)]
        timings = self.spark.createDataFrame(
            rows, "engine STRING, algorithm STRING, repetition INT, seconds DOUBLE, "
                  "vertices BIGINT, edges BIGINT, application_id STRING")
        summary = timing_summary(timings)
        self.assertEqual([s["algorithm"] for s in summary], ["degrees", "components", "pagerank"])
        self.assertEqual((summary[0]["graphframes_median"], summary[0]["graphx_median"]), (6.0, 2.0))
        self.assertAlmostEqual(summary[0]["ratio"], 3.0)
        self.assertIn("3.00x", format_summary(summary))
        with self.assertRaises(ValueError):
            timing_summary(timings.filter("engine = 'graphx'"))


if __name__ == "__main__":
    unittest.main()
