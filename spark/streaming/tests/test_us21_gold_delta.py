"""ST-21-01 tests: generic Gold Delta writer.

By default the tables are written in a local temporary folder.
With SAHLPAY_RUN_MINIO_TESTS=1 they are written in MinIO under
s3a://lake/_tests/us21/<run id>/ and removed at the end.
"""

import json
import os
import shutil
import tempfile
import unittest

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

from spark.streaming.us20_kpi_contract import KPI_CITY_TUMBLING_SCHEMA
from spark.streaming.us21_gold_delta import (
    CHECKPOINT_ROOT,
    GOLD_KPI_CITY_10MIN,
    GOLD_KPI_CITY_SLIDING,
    GOLD_ROOT,
    GOLD_TABLES,
    start_gold_delta_sink,
)


USE_MINIO = os.environ.get("SAHLPAY_RUN_MINIO_TESTS") == "1"


def kpi_row(start, city, count, total):
    hour, minute = start
    return {
        "window_start": f"2026-11-07T{hour:02d}:{minute:02d}:00Z",
        "window_end": f"2026-11-07T{hour:02d}:{minute + 10:02d}:00Z",
        "city": city,
        "event_count": count,
        "total_mad": total,
        "average_mad": round(total / count, 2),
        "completed_count": count,
        "rejected_count": 0,
        "rejection_rate": 0.0,
    }


BATCH_1 = [
    kpi_row((10, 0), "Rabat", 2, 200.00),
    kpi_row((10, 0), "Fes", 1, 50.00),
    kpi_row((10, 10), "Rabat", 4, 410.00),
]

BATCH_2 = [
    kpi_row((10, 20), "Rabat", 1, 30.00),
    kpi_row((10, 20), "Agadir", 3, 120.00),
]


class TestUS21GoldDelta(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        builder = (
            SparkSession.builder
            .appName("SahlPay-US21-GoldDelta-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
        )

        if USE_MINIO:
            builder = (
                builder
                .config(
                    "spark.hadoop.fs.s3a.access.key",
                    os.environ["MINIO_ROOT_USER"],
                )
                .config(
                    "spark.hadoop.fs.s3a.secret.key",
                    os.environ["MINIO_ROOT_PASSWORD"],
                )
            )

        cls.spark = builder.getOrCreate()
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def setUp(self):
        run_id = uuid4().hex[:12]

        if USE_MINIO:
            self.root = f"s3a://lake/_tests/us21/{run_id}/"
        else:
            local = tempfile.mkdtemp(prefix="us21-gold-")
            self.addCleanup(shutil.rmtree, local, True)
            self.root = Path(local).as_uri() + "/"

        self.addCleanup(self.delete, self.root)

        self.table = self.root + "kpi_city_10min/"
        self.checkpoint = self.root + "checkpoints/kpi_city_10min/"

        # The KPI fixture is a local JSON stream (file source).
        self.source = Path(tempfile.mkdtemp(prefix="us21-source-"))
        self.addCleanup(shutil.rmtree, self.source, True)

    # Hadoop FileSystem helpers (local folder or MinIO).

    def hadoop_path(self, uri):
        return self.spark._jvm.org.apache.hadoop.fs.Path(uri)

    def filesystem(self, uri):
        configuration = self.spark.sparkContext._jsc.hadoopConfiguration()
        return self.hadoop_path(uri).getFileSystem(configuration)

    def exists(self, uri):
        return self.filesystem(uri).exists(self.hadoop_path(uri))

    def delete(self, uri):
        if self.exists(uri):
            self.filesystem(uri).delete(self.hadoop_path(uri), True)

    # Fixture stream.

    def write_batch(self, name, rows):
        (self.source / name).write_text(
            "\n".join(json.dumps(row) for row in rows) + "\n",
            encoding="utf-8",
        )

    def kpi_stream(self):
        return (
            self.spark.readStream
            .schema(KPI_CITY_TUMBLING_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(self.source))
        )

    def run_available_now(self):
        query = start_gold_delta_sink(
            self.kpi_stream(),
            self.table,
            self.checkpoint,
            available_now=True,
        )
        query.awaitTermination()
        return query

    def read_gold(self):
        return self.spark.read.format("delta").load(self.table)

    # Tests.

    def test_delta_table_created_with_log(self):
        self.write_batch("01.jsonl", BATCH_1)
        self.run_available_now()

        self.assertTrue(self.exists(self.table + "_delta_log/"))
        self.assertTrue(
            self.exists(
                self.table + "_delta_log/00000000000000000000.json"
            )
        )
        self.assertEqual(self.read_gold().count(), 3)

    def test_content_matches_fixture(self):
        self.write_batch("01.jsonl", BATCH_1)
        self.run_available_now()

        rows = {
            (r["window_start"], r["city"]): (r["event_count"], r["total_mad"])
            for r in self.read_gold().collect()
        }

        self.assertEqual(
            rows,
            {
                (datetime(2026, 11, 7, 10, 0), "Rabat"): (2, Decimal("200.00")),
                (datetime(2026, 11, 7, 10, 0), "Fes"): (1, Decimal("50.00")),
                (datetime(2026, 11, 7, 10, 10), "Rabat"): (4, Decimal("410.00")),
            },
        )
        self.assertEqual(
            self.read_gold().schema.fieldNames(),
            KPI_CITY_TUMBLING_SCHEMA.fieldNames(),
        )

    def test_restart_appends_only_new_data(self):
        self.write_batch("01.jsonl", BATCH_1)
        self.run_available_now()

        # Same checkpoint: only the new file is processed.
        self.write_batch("02.jsonl", BATCH_2)
        self.run_available_now()

        self.assertEqual(self.read_gold().count(), 5)

    def test_rejects_batch_dataframe(self):
        static = self.spark.createDataFrame([], KPI_CITY_TUMBLING_SCHEMA)

        with self.assertRaises(ValueError):
            start_gold_delta_sink(static, self.table, self.checkpoint)

    def test_rejects_checkpoint_inside_table(self):
        with self.assertRaises(ValueError):
            start_gold_delta_sink(
                self.kpi_stream(), self.table, self.table + "_checkpoint/"
            )

    def test_rejects_production_checkpoint_for_test_table(self):
        with self.assertRaises(ValueError):
            start_gold_delta_sink(
                self.kpi_stream(),
                self.table,
                GOLD_KPI_CITY_10MIN.checkpoint_path,
            )

    def test_rejects_checkpoint_of_another_gold_table(self):
        with self.assertRaises(ValueError):
            start_gold_delta_sink(
                self.kpi_stream(),
                GOLD_KPI_CITY_10MIN.path,
                GOLD_KPI_CITY_SLIDING.checkpoint_path,
            )

    def test_rejects_checkpoint_used_by_running_query(self):
        self.write_batch("01.jsonl", BATCH_1)

        running = start_gold_delta_sink(
            self.kpi_stream(),
            self.table,
            self.checkpoint,
            processing_time="1 second",
        )
        self.addCleanup(running.stop)

        with self.assertRaises(ValueError):
            start_gold_delta_sink(
                self.kpi_stream(),
                self.root + "other_table/",
                self.checkpoint,
            )

    def test_gold_table_paths(self):
        names = [table.name for table in GOLD_TABLES]

        self.assertEqual(
            names, ["kpi_city_10min", "kpi_city_sliding", "wallet_sessions",
                    "kpi_city_category_10min", "kpi_city_category_sliding"]
        )
        self.assertEqual(len({t.path for t in GOLD_TABLES}), 5)
        self.assertEqual(len({t.checkpoint_path for t in GOLD_TABLES}), 5)

        for table in GOLD_TABLES:
            self.assertTrue(table.path.startswith(GOLD_ROOT))
            self.assertTrue(table.checkpoint_path.startswith(CHECKPOINT_ROOT))


if __name__ == "__main__":
    unittest.main(verbosity=2)
