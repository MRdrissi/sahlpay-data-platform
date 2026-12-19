"""ST-22-03: recovery of the Gold Delta queries (US-21).

Silver test files (those of ST-21-02) -> crash switch -> the three
US-20 KPIs -> the three Gold Delta tables (start_gold_queries).

    crash during the batch  : replayed, written once
    crash after the Delta commit, before commits/N (simulated by
    deleting commits/N): replayed by Spark, skipped by Delta thanks
    to txn(appId = queryId, version = epochId)

Every recovered Gold table must equal a run without failure.
Needs MinIO: run with SAHLPAY_RUN_MINIO_TESTS=1.
"""

import unittest

from pathlib import Path

from pyspark.sql import functions as F

from spark.streaming.run_us21_gold import (
    GOLD_JOBS,
    read_silver_stream,
    start_gold_queries,
    stop_queries,
)
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.tests.fault_tolerance import (
    USE_MINIO,
    Harness,
    build_test_spark,
    with_crash_switch,
)
from spark.streaming.tests.test_us20_tumbling import write_jsonl
from spark.streaming.tests.test_us21_gold_pipeline import SILVER_BATCHES
from spark.streaming.us21_delta_history import describe_history


TABLES = [table.name for table, _ in GOLD_JOBS]


@unittest.skipUnless(USE_MINIO, "Needs MinIO: set SAHLPAY_RUN_MINIO_TESTS=1.")
class TestUS22GoldRecovery(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_test_spark("SahlPay-US22-GoldRecovery-Tests")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        self.harness = Harness(self.spark, "gold")
        self.addCleanup(self.harness.cleanup)

        self.published = 0

    # Silver input: one Parquet file per micro-batch.

    def silver_dir(self, prefix):
        directory = Path(self.harness.local) / f"silver-{prefix}"
        directory.mkdir(exist_ok=True)
        return directory

    def publish_silver(self, prefix, batches):
        for rows in batches:
            self.published += 1
            work = Path(self.harness.local) / f"staging-{self.published}"
            jsonl = Path(self.harness.local) / f"batch-{self.published}.jsonl"
            write_jsonl(jsonl, rows)

            (
                self.spark.read.schema(SILVER_CLEAN_SCHEMA).json(str(jsonl))
                .coalesce(1).write.parquet(str(work))
            )
            part = next(work.glob("part-*.parquet"))
            part.replace(self.silver_dir(prefix) / f"batch-{self.published:02d}.parquet")

    # Gold queries.

    def locations(self, prefix):
        return {
            name: (
                self.harness.path(f"{prefix}/gold/{name}"),
                self.harness.path(f"{prefix}/checkpoints/{name}"),
            )
            for name in TABLES
        }

    def start(self, prefix, locations):
        silver = with_crash_switch(
            read_silver_stream(
                self.spark, str(self.silver_dir(prefix)), max_files_per_trigger=1
            ),
            self.harness.crash_switch,
            column="tx_id",
        )
        queries = start_gold_queries(
            silver, locations=locations, available_now=True
        )
        self.addCleanup(stop_queries, queries)
        return queries

    def run_to_end(self, prefix, locations):
        queries = self.start(prefix, locations)
        for query in queries.values():
            query.awaitTermination()
        return queries

    def run_to_crash(self, prefix, locations):
        queries = self.start(prefix, locations)
        for query in queries.values():
            self.harness.run_until_crash(query)

    # Gold content and Delta log.

    def rows(self, locations, name):
        path, _ = locations[name]
        frame = self.spark.read.format("delta").load(path)
        return sorted(tuple(row) for row in frame.collect())

    def history(self, locations, name):
        path, _ = locations[name]
        return describe_history(self.spark, path).collect()

    def txn_actions(self, locations, name):
        path, _ = locations[name]
        return [
            (row["appId"], row["version"])
            for row in self.spark.read.json(path + "_delta_log/*.json")
            .where(F.col("txn").isNotNull())
            .select("txn.appId", "txn.version").collect()
        ]

    def reference(self):
        """Same input, same query, no failure."""

        locations = self.locations("reference")
        self.publish_silver("reference", SILVER_BATCHES)
        self.run_to_end("reference", locations)
        return {name: self.rows(locations, name) for name in TABLES}

    def assert_epochs_written_once(self, locations):
        for name in TABLES:
            epochs = [row["epoch_id"] for row in self.history(locations, name)]
            self.assertEqual(len(epochs), len(set(epochs)), name)

    # Tests.

    def test_crash_during_batch_equals_run_without_failure(self):
        expected = self.reference()

        # Same input and query, with a failure during the 4th file.
        locations = self.locations("crash")

        self.publish_silver("crash", SILVER_BATCHES[:3])
        self.run_to_end("crash", locations)

        self.harness.arm_crash()
        self.publish_silver("crash", SILVER_BATCHES[3:])
        self.run_to_crash("crash", locations)

        for name in TABLES:
            _, checkpoint = locations[name]
            self.assertTrue(self.harness.uncommitted_batches(checkpoint), name)

        self.harness.disarm_crash()
        self.run_to_end("crash", locations)

        for name in TABLES:
            _, checkpoint = locations[name]
            self.assertEqual(self.harness.uncommitted_batches(checkpoint), [], name)
            self.assertEqual(self.rows(locations, name), expected[name], name)

        self.assert_epochs_written_once(locations)

    def test_crash_after_delta_commit_is_not_written_twice(self):
        locations = self.locations("after-commit")
        self.publish_silver("after-commit", SILVER_BATCHES)
        self.run_to_end("after-commit", locations)

        before = {}
        for name in TABLES:
            _, checkpoint = locations[name]
            last = self.harness.offset_batches(checkpoint)[-1]

            # Delta committed batch "last", the checkpoint did not.
            self.harness.delete(f"{checkpoint}commits/{last}")
            self.assertEqual(self.harness.uncommitted_batches(checkpoint), [last])

            before[name] = (
                last,
                self.rows(locations, name),
                [r["version"] for r in self.history(locations, name)],
            )

        self.run_to_end("after-commit", locations)

        for name in TABLES:
            last, rows, versions = before[name]
            _, checkpoint = locations[name]

            # Spark replayed the batch and committed it again...
            self.assertIn(last, self.harness.commit_batches(checkpoint), name)
            # ...but Delta skipped it: no new data, no new version.
            self.assertEqual(self.rows(locations, name), rows, name)
            self.assertEqual(
                [r["version"] for r in self.history(locations, name)],
                versions,
                name,
            )

        self.assert_epochs_written_once(locations)

    def test_txn_identifies_query_and_epoch(self):
        locations = self.locations("txn")
        self.publish_silver("txn", SILVER_BATCHES)
        queries = self.run_to_end("txn", locations)

        for name in TABLES:
            txns = self.txn_actions(locations, name)
            epochs = {row["epoch_id"] for row in self.history(locations, name)}

            self.assertEqual({app for app, _ in txns}, {queries[name].id}, name)
            self.assertEqual({version for _, version in txns}, epochs, name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
