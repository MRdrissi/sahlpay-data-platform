"""ST-21-03 tests: DESCRIBE HISTORY and time travel.

A test Delta table is written in three micro-batches with the
Gold writer (ST-21-01): versions 0, 1 and 2 hold 2, 5 and 6 rows.
Local temporary folder by default, MinIO under
s3a://lake/_tests/us21/<run id>/ with SAHLPAY_RUN_MINIO_TESTS=1.
"""

import json
import os
import shutil
import tempfile
import time
import unittest

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from spark.streaming.us20_kpi_contract import KPI_CITY_TUMBLING_SCHEMA
from spark.streaming.us21_delta_history import (
    STREAMING_UPDATE,
    compare_versions,
    describe_history,
    latest_version,
    read_at,
    read_version,
)
from spark.streaming.us21_gold_delta import start_gold_delta_sink
from spark.streaming.tests.test_us21_gold_delta import kpi_row


USE_MINIO = os.environ.get("SAHLPAY_RUN_MINIO_TESTS") == "1"

BATCHES = [
    [kpi_row((10, 0), "Rabat", 2, 200.00),
     kpi_row((10, 0), "Fes", 1, 50.00)],
    [kpi_row((10, 10), "Rabat", 4, 410.00),
     kpi_row((10, 10), "Fes", 2, 90.00),
     kpi_row((10, 10), "Agadir", 1, 15.00)],
    [kpi_row((10, 20), "Rabat", 1, 30.00)],
]

# Version -> total rows in the table.
EXPECTED_COUNTS = {0: 2, 1: 5, 2: 6}


class TestUS21DeltaHistory(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        builder = (
            SparkSession.builder
            .appName("SahlPay-US21-History-Tests")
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

        # One table for all tests, written once.
        cls.work = Path(tempfile.mkdtemp(prefix="us21-history-"))
        cls.addClassCleanup(shutil.rmtree, cls.work, True)

        if USE_MINIO:
            cls.root = f"s3a://lake/_tests/us21/{uuid4().hex[:12]}/"
        else:
            cls.root = (cls.work / "gold").as_uri() + "/"

        cls.addClassCleanup(cls.delete, cls.root)

        cls.table = cls.root + "history_table/"
        cls.checkpoint = cls.root + "checkpoints/history_table/"
        cls.source = cls.work / "source"
        cls.source.mkdir()

        cls.query_ids = set()

        for index, rows in enumerate(BATCHES, start=1):
            (cls.source / f"{index:02d}.jsonl").write_text(
                "\n".join(json.dumps(row) for row in rows) + "\n",
                encoding="utf-8",
            )

            # Same checkpoint: one new file = one micro-batch.
            query = start_gold_delta_sink(
                cls.spark.readStream
                .schema(KPI_CITY_TUMBLING_SCHEMA)
                .option("maxFilesPerTrigger", 1)
                .json(str(cls.source)),
                cls.table,
                cls.checkpoint,
                available_now=True,
            )
            query.awaitTermination()
            cls.query_ids.add(query.id)

            # Distinct commit timestamps for timestampAsOf.
            time.sleep(1.5)

    @classmethod
    def delete(cls, uri):
        path = cls.spark._jvm.org.apache.hadoop.fs.Path(uri)
        filesystem = path.getFileSystem(
            cls.spark.sparkContext._jsc.hadoopConfiguration()
        )
        if filesystem.exists(path):
            filesystem.delete(path, True)

    def history(self):
        return describe_history(self.spark, self.table).collect()

    def test_history_has_streaming_updates(self):
        rows = self.history()

        self.assertEqual([r["version"] for r in rows], [0, 1, 2])
        self.assertTrue(all(r["operation"] == STREAMING_UPDATE for r in rows))
        self.assertTrue(all(r["output_mode"] == "Append" for r in rows))
        self.assertEqual(
            [r["num_output_rows"] for r in rows],
            [len(batch) for batch in BATCHES],
        )

    def test_epoch_and_query_ids(self):
        rows = self.history()

        # One micro-batch per version, never committed twice.
        self.assertEqual([r["epoch_id"] for r in rows], [0, 1, 2])

        # The query id is stored in the checkpoint: the same
        # for the three runs.
        self.assertEqual({r["query_id"] for r in rows}, self.query_ids)
        self.assertEqual(len(self.query_ids), 1)

    def test_version_as_of_zero_is_initial_state(self):
        initial = read_version(self.spark, self.table, 0)

        self.assertEqual(initial.count(), 2)
        self.assertEqual(
            {(r["city"], r["event_count"]) for r in initial.collect()},
            {("Rabat", 2), ("Fes", 1)},
        )

    def test_each_version_count(self):
        for version, count in EXPECTED_COUNTS.items():
            self.assertEqual(
                read_version(self.spark, self.table, version).count(),
                count,
                f"version {version}",
            )
        self.assertEqual(latest_version(self.spark, self.table), 2)

    @staticmethod
    def after_commit(row):
        """One second after a commit, to the second.

        The history gives the commit time to the second while the
        commit happened a fraction of a second later: one second
        later is after commit v and, commits being more than 1.5 s
        apart, still before commit v + 1.
        """

        moment = row["timestamp"].replace(microsecond=0) + timedelta(seconds=1)
        return moment.strftime("%Y-%m-%d %H:%M:%S")

    def test_timestamp_as_of(self):
        rows = self.history()

        # Every version except the last one: a moment between two
        # commits returns the older one.
        for row in rows[:-1]:
            timestamp = self.after_commit(row)
            self.assertEqual(
                read_at(self.spark, self.table, timestamp).count(),
                EXPECTED_COUNTS[row["version"]],
                f"timestampAsOf {timestamp}",
            )

    def test_timestamp_after_last_commit_rejected(self):
        # Delta refuses a date after the latest commit: the last
        # version is read with versionAsOf (or without option).
        last = self.history()[-1]

        with self.assertRaises(AnalysisException):
            read_at(self.spark, self.table, self.after_commit(last)).count()

    def test_compare_versions(self):
        diff = compare_versions(self.spark, self.table, 0, 1)

        self.assertEqual((diff.old_count, diff.new_count), (2, 5))
        self.assertEqual(diff.added_count, 3)
        self.assertEqual(diff.removed_count, 0)
        self.assertEqual(
            {r["city"] for r in diff.added.collect()},
            {"Rabat", "Fes", "Agadir"},
        )

    def test_unknown_version_rejected(self):
        with self.assertRaises(ValueError):
            read_version(self.spark, self.table, 99)


if __name__ == "__main__":
    unittest.main(verbosity=2)
