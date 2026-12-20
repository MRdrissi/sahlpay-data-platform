"""ST-21-02 tests: Silver stream -> three Gold Delta tables.

The Silver fixture reuses the US-20 reference events, so the
expected Gold contents are exactly the US-20 expected KPIs.
Gold tables go to a local temporary folder, or to MinIO under
s3a://lake/_tests/us21/<run id>/ with SAHLPAY_RUN_MINIO_TESTS=1.
"""

import os
import shutil
import tempfile
import unittest

from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.run_us21_gold import (
    GOLD_JOBS,
    delta_version,
    read_silver_stream,
    start_gold_queries,
    stop_queries,
)
from spark.streaming.tests.test_us20_session import (
    EXPECTED as SESSION_EXPECTED,
    SESSION_BATCH_1,
    SESSION_BATCH_2,
    SESSION_BATCH_3,
    as_session_dict,
)
from spark.streaming.tests.test_us20_sliding import (
    EXPECTED as SLIDING_EXPECTED,
)
from spark.streaming.tests.test_us20_tumbling import (
    EXPECTED as TUMBLING_EXPECTED,
    as_dict,
    make_event,
    write_jsonl,
)


USE_MINIO = os.environ.get("SAHLPAY_RUN_MINIO_TESTS") == "1"

# Same events as US-20 (wallets assigned for sessions), then two
# events at 08:50 and 08:51: watermark 08:41 closes every
# reference window and session.
SILVER_BATCHES = [
    SESSION_BATCH_1,
    SESSION_BATCH_2,
    SESSION_BATCH_3,
    [make_event(9, 50, "Fes", "COMPLETED", 10)],
    [make_event(10, 51, "Fes", "COMPLETED", 10)],
]

EXPECTED_GOLD = {
    "kpi_city_10min": (TUMBLING_EXPECTED, as_dict),
    "kpi_city_sliding": (SLIDING_EXPECTED, as_dict),
    "wallet_sessions": (SESSION_EXPECTED, as_session_dict),
}


class TestUS21GoldPipeline(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        builder = (
            SparkSession.builder
            .appName("SahlPay-US21-GoldPipeline-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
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

        # Silver fixture: local Parquet files, one per micro-batch.
        work = Path(tempfile.mkdtemp(prefix="us21-pipeline-"))
        self.addCleanup(shutil.rmtree, work, True)
        self.work = work
        self.silver = work / "silver"
        self.silver.mkdir()

        if USE_MINIO:
            self.root = f"s3a://lake/_tests/us21/{run_id}/"
        else:
            self.root = (work / "gold").as_uri() + "/"

        self.addCleanup(self.delete, self.root)

        self.locations = {
            table.name: (
                f"{self.root}{table.name}/",
                f"{self.root}checkpoints/{table.name}/",
            )
            for table, _ in GOLD_JOBS
        }

    # Helpers.

    def delete(self, uri):
        jvm = self.spark._jvm
        path = jvm.org.apache.hadoop.fs.Path(uri)
        filesystem = path.getFileSystem(
            self.spark.sparkContext._jsc.hadoopConfiguration()
        )
        if filesystem.exists(path):
            filesystem.delete(path, True)

    def publish(self, index, rows):
        """Write one Silver batch as a single Parquet file."""

        jsonl = self.work / f"batch-{index}.jsonl"
        staging = self.work / f"staging-{index}"
        write_jsonl(jsonl, rows)

        (
            self.spark.read.schema(SILVER_CLEAN_SCHEMA).json(str(jsonl))
            .coalesce(1)
            .write.parquet(str(staging))
        )

        part = next(staging.glob("part-*.parquet"))
        part.replace(self.silver / f"batch-{index:02d}.parquet")

    def start(self, available_now=False):
        queries = start_gold_queries(
            read_silver_stream(
                self.spark, str(self.silver), max_files_per_trigger=1
            ),
            locations=self.locations,
            processing_time="1 second",
            available_now=available_now,
        )
        self.addCleanup(stop_queries, queries)
        return queries

    def process(self, queries):
        # Second pass: the watermark moved at the end of the batch.
        for _ in range(2):
            for query in queries.values():
                query.processAllAvailable()

    def gold(self, name):
        path, _ = self.locations[name]
        return self.spark.read.format("delta").load(path)

    def gold_count(self, name):
        path, _ = self.locations[name]
        if delta_version(self.spark, path) < 0:
            return 0
        return self.gold(name).count()

    def assert_expected_gold(self):
        for name, (expected, convert) in EXPECTED_GOLD.items():
            self.assertEqual(convert(self.gold(name)), expected, name)

    # Tests.

    def test_three_queries_start(self):
        queries = self.start()

        self.assertEqual(
            sorted(queries),
            ["kpi_city_10min", "kpi_city_category_10min",
             "kpi_city_category_sliding", "kpi_city_sliding", "wallet_sessions"],
        )
        self.assertTrue(all(q.isActive for q in queries.values()))
        self.assertEqual(
            len({q.id for q in queries.values()}), 5
        )

    def test_gold_contents_equal_expected_kpis(self):
        queries = self.start()

        for index, rows in enumerate(SILVER_BATCHES, start=1):
            self.publish(index, rows)
            self.process(queries)

        self.assert_expected_gold()

    def test_versions_grow_with_non_empty_batches(self):
        queries = self.start()
        versions = {name: [] for name in queries}
        counts = {name: [] for name in queries}

        for index, rows in enumerate(SILVER_BATCHES, start=1):
            self.publish(index, rows)
            self.process(queries)

            for name in queries:
                path, _ = self.locations[name]
                versions[name].append(delta_version(self.spark, path))
                counts[name].append(self.gold_count(name))

        for name in queries:
            self.assertEqual(versions[name], sorted(versions[name]), name)

            for step in range(1, len(SILVER_BATCHES)):
                if counts[name][step] > counts[name][step - 1]:
                    self.assertGreater(
                        versions[name][step],
                        versions[name][step - 1],
                        f"{name}: new rows without a new Delta version",
                    )

            # The table exists once a batch has been committed.
            self.assertGreaterEqual(versions[name][-1], 0, name)

    def test_available_now(self):
        for index, rows in enumerate(SILVER_BATCHES, start=1):
            self.publish(index, rows)

        queries = self.start(available_now=True)

        for query in queries.values():
            query.awaitTermination()

        self.assertTrue(all(not q.isActive for q in queries.values()))
        self.assert_expected_gold()

    def test_clean_stop(self):
        queries = self.start()

        stop_queries(queries)

        self.assertTrue(all(not q.isActive for q in queries.values()))
        self.assertEqual(
            [q for q in self.spark.streams.active
             if q.id in {x.id for x in queries.values()}],
            [],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
