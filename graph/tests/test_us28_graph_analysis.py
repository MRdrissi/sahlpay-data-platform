"""ST-28-01. Local by default. US28_TEST_MINIO=1 uses an isolated S3A prefix."""

import json
import os
import sys
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType

ROOT = Path(__file__).resolve().parents[2]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from graph.graphframes.graph_analysis_contract import (
    GRAPH_ANALYSIS_SCHEMA, GRAPH_ANALYSIS_TEST_ROOT, RULE_VERSION,
    read_graph_analysis, write_graph_analysis,
)
from graph.graphframes.us27_rules import ANOMALY_TYPES


FIXTURES = ROOT / "graph" / "fixtures"
MINIO = os.getenv("US28_TEST_MINIO") == "1"


class TestGraphAnalysis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        builder = (SparkSession.builder.appName("SahlPay-US28-Contract")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.shuffle.partitions", "4"))
        if MINIO:
            builder = (builder
                       .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
                       .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"]))
            cls.root = GRAPH_ANALYSIS_TEST_ROOT + uuid4().hex + "/"
        else:
            builder = builder.master("local[2]").config("spark.ui.enabled", "false")
            temp = TemporaryDirectory()
            cls.addClassCleanup(temp.cleanup)
            cls.root = Path(temp.name).as_uri() + "/"
        cls.spark = builder.getOrCreate()
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        # Only the driver sees the read-only graph mount. Spark SQL parses
        # the small fixture without opening a local path on the workers.
        raw = (FIXTURES / "us28" / "graph_analysis.json").read_text(encoding="utf-8")
        parsed = F.from_json(F.lit(raw), ArrayType(GRAPH_ANALYSIS_SCHEMA),
                             {"mode": "FAILFAST", "timeZone": "UTC"})
        cls.signals = cls.spark.range(1).select(F.explode(parsed).alias("s")).select("s.*")
        cls.path = cls.root + "graph_analysis/"

    def test_fixture_matches_us23_edges(self):
        edges = {}
        for line in (FIXTURES / "us23" / "edges.jsonl").read_text(encoding="utf-8").splitlines():
            e = json.loads(line, parse_float=Decimal)
            edges[e["src"], e["dst"], e["relation"]] = (e["tx_count"], e["total_mad"])
        rows = self.signals.collect()
        self.assertCountEqual([r.anomaly_type for r in rows], ANOMALY_TYPES)
        for row in rows:
            self.assertEqual(row.rule_version, RULE_VERSION)
            self.assertEqual(row.score, 1.0)
            self.assertEqual(len(row.edges), 3)
            self.assertCountEqual([e.src for e in row.edges], row.members)
            for edge in row.edges:
                self.assertEqual((edge.tx_count, edge.total_mad), edges[edge.src, edge.dst, edge.relation])
            if row.anomaly_type == "transfer_cycle":
                self.assertCountEqual([e.dst for e in row.edges], row.members)
            else:
                self.assertEqual({e.dst for e in row.edges}, {row.entity_id})

    def test_schema_rejects_missing_or_mistyped_columns(self):
        for bad in (self.signals.drop("edges"), self.signals.withColumn("score", F.lit("1"))):
            with self.assertRaisesRegex(ValueError, "schema"):
                write_graph_analysis(bad, self.root + "invalid/")

    def test_invalid_rows_are_rejected(self):
        for name, value in (
            ("anomaly_type", F.lit("unknown")), ("entity_id", F.lit(" ")),
            ("members", F.array(F.lit("W-001"), F.lit("W-001"))),
            ("edges", F.expr("slice(edges, 1, 0)")), ("score", F.lit(float("nan"))),
            ("detected_at", F.lit(None).cast("timestamp")),
        ):
            with self.subTest(column=name), self.assertRaisesRegex(ValueError, "snapshot"):
                write_graph_analysis(self.signals.withColumn(name, value), self.root + "invalid/")

    def test_overwrite_removes_obsolete_partitions(self):
        path = self.root + "overwrite_check/"
        conf = self.spark.conf
        key = "spark.sql.sources.partitionOverwriteMode"
        old_mode = conf.get(key)
        self.addCleanup(conf.set, key, old_mode)
        conf.set(key, "dynamic")
        write_graph_analysis(self.signals, path)
        one = self.signals.filter("anomaly_type = 'collector'")
        write_graph_analysis(one, path)
        self.assertEqual(read_graph_analysis(self.spark, path).collect(), one.collect())
        with self.assertRaisesRegex(ValueError, "snapshot"):
            write_graph_analysis(self.signals.limit(0), path)
        self.assertEqual(read_graph_analysis(self.spark, path).collect(), one.collect())

    def test_partitioned_parquet_round_trip(self):
        key = "spark.sql.parquet.outputTimestampType"
        before = self.spark.conf.get(key)
        write_graph_analysis(self.signals, self.path)
        self.assertEqual(self.spark.conf.get(key), before)
        restored = read_graph_analysis(self.spark, self.path)
        self.assertEqual(restored.schema, GRAPH_ANALYSIS_SCHEMA)
        self.assertCountEqual(restored.collect(), self.signals.collect())
        paths = restored.inputFiles()
        self.assertTrue(paths)
        self.assertTrue(all(p.endswith(".parquet") for p in paths))
        parts = {p.rsplit("/", 2)[-2] for p in paths}
        self.assertEqual(parts, {"anomaly_type=" + t for t in ANOMALY_TYPES})
        print("\n===== ST-28-01 | GRAPH ANALYSIS =====")
        print(f"Spark {self.spark.version} | master={self.spark.sparkContext.master}")
        print("Application:", self.spark.sparkContext.applicationId)
        print("Destination:", self.path)
        print("Partitions:", ", ".join(sorted(parts)))
        print(f"Columns={len(restored.columns)} | Rows=3 | Parquet files={len(paths)}")
        print("Schema and content read-back OK", flush=True)


if __name__ == "__main__":
    result = unittest.main(verbosity=2, exit=False)
    if not result.result.wasSuccessful():
        raise SystemExit(1)
    print("US-28 CONTRACT OK")
