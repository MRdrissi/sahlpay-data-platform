"""MinIO integration test for the persistent Bronze checkpoint."""

import json
import os
import tempfile
import unittest

from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)

from spark.streaming.us16_bronze_sink import (
    BRONZE_RAW_PATH,
    BRONZE_CHECKPOINT_PATH,
    start_bronze_sink,
)


@unittest.skipUnless(
    os.environ.get("SAHLPAY_RUN_MINIO_TESTS") == "1",
    "MinIO integration test must be explicitly enabled.",
    )
class TestBronzeCheckpointMinIO(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US16-Checkpoint-MinIO-Tests")
            .config("spark.sql.session.timeZone", TIMEZONE)
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.hadoop.fs.s3a.access.key",
                os.environ["MINIO_ROOT_USER"],
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                os.environ["MINIO_ROOT_PASSWORD"],
            )
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @staticmethod
    def make_event(number):
        return {
            "tx_id": f"TX-CHECKPOINT-{number:03d}",
            "type": "P2M",
            "payer_wallet": "W-001",
            "payee_id": "M-001",
            "device_id": "DEV-001",
            "city": "Rabat",
            "channel": "APP",
            "status": "COMPLETED",
            "amount_mad": 100.25,
            "event_time": "2026-12-01T10:00:00Z",
        }

    def get_hadoop_path(self, uri):
        return self.spark._jvm.org.apache.hadoop.fs.Path(uri)

    def get_filesystem(self, uri):
        path = self.get_hadoop_path(uri)

        configuration = (
            self.spark.sparkContext
            ._jsc.hadoopConfiguration()
        )

        return path.getFileSystem(configuration)

    def path_exists(self, uri):
        filesystem = self.get_filesystem(uri)

        return filesystem.exists(
            self.get_hadoop_path(uri)
        )

    def list_batch_ids(self, uri):
        filesystem = self.get_filesystem(uri)

        statuses = filesystem.listStatus(
            self.get_hadoop_path(uri)
        )

        return {
            status.getPath().getName()
            for status in statuses
            if status.isFile()
               and status.getPath().getName().isdigit()
        }

    def test_persistent_checkpoint_in_minio(self):
        run_id = uuid4().hex

        test_root = (
            f"s3a://lake/tests/us-16/{run_id}/"
        )

        destination_path = test_root + "data/"
        checkpoint_path = test_root + "checkpoint/"

        offsets_path = checkpoint_path + "offsets/"
        commits_path = checkpoint_path + "commits/"

        print("\n===== US-16 CHECKPOINT VALIDATION =====")
        print(f"Run ID: {run_id}")
        print(f"Data path: {destination_path}")
        print(f"Checkpoint path: {checkpoint_path}")

        self.assertNotEqual(
            destination_path, BRONZE_RAW_PATH
        )

        self.assertNotEqual(
            checkpoint_path, BRONZE_CHECKPOINT_PATH
        )

        self.assertNotEqual(
            destination_path, checkpoint_path
        )

        # Never reuse an existing test destination.
        self.assertFalse(self.path_exists(test_root))

        expected = [
            self.make_event(number)
            for number in range(1, 5)
        ]

        with tempfile.TemporaryDirectory() as temp_dir:
            source = Path(temp_dir) / "source"
            source.mkdir()

            # Two deterministic input files.
            # One file per trigger gives two data batches.
            for index in range(2):
                path = source / f"batch-{index}.json"

                events = expected[
                    index * 2:(index + 1) * 2
                ]

                with path.open(
                        "w", encoding="utf-8"
                ) as file:
                    for event in events:
                        file.write(
                            json.dumps(event) + "\n"
                        )

            stream = (
                self.spark.readStream
                .schema(TRANSACTION_SCHEMA)
                .option(
                    "timestampFormat", TIMESTAMP_FORMAT
                )
                .option("timeZone", TIMEZONE)
                .option("mode", "FAILFAST")
                .option("maxFilesPerTrigger", 1)
                .json(source.as_uri())
            )

            self.assertTrue(stream.isStreaming)

            query = start_bronze_sink(
                stream,
                destination_path=destination_path,
                checkpoint_path=checkpoint_path,
                available_now=True,
            )

            try:
                self.assertTrue(
                    query.awaitTermination(180),
                    "Streaming query did not terminate.",
                )

                self.assertIsNone(query.exception())

            finally:
                if query.isActive:
                    query.stop()

            self.assertFalse(query.isActive)

            # Verify persisted objects after query termination.
            self.assertTrue(
                self.path_exists(destination_path)
            )

            self.assertTrue(
                self.path_exists(checkpoint_path)
            )

            self.assertTrue(
                self.path_exists(offsets_path)
            )

            self.assertTrue(
                self.path_exists(commits_path)
            )

            self.assertTrue(
                self.path_exists(
                    checkpoint_path + "metadata"
                )
            )

            offset_ids = self.list_batch_ids(
                offsets_path
            )

            commit_ids = self.list_batch_ids(
                commits_path
            )

            self.assertTrue(
                {"0", "1"}.issubset(offset_ids)
            )

            self.assertEqual(offset_ids, commit_ids)

            persisted = (
                self.spark.read
                .schema(TRANSACTION_SCHEMA)
                .option(
                    "timestampFormat", TIMESTAMP_FORMAT
                )
                .option("timeZone", TIMEZONE)
                .json(destination_path)
            )

            actual_ids = sorted(
                row.tx_id
                for row in persisted.select("tx_id").collect()
            )

            expected_ids = sorted(
                event["tx_id"] for event in expected
            )

            self.assertEqual(actual_ids, expected_ids)

            print(
                "Offset batches:",
                sorted(offset_ids, key=int),
            )

            print(
                "Committed batches:",
                sorted(commit_ids, key=int),
            )

            print("Persisted transactions:", len(actual_ids))
            print("Query terminated: True")
            print("Production checkpoint isolated: True")
            print("CHECKPOINT VALIDATION PASSED")


if __name__ == "__main__":
    unittest.main(verbosity=2)
