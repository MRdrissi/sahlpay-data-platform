"""ST-19-04: Local tests of the Silver Parquet sink.

The three fixture files are played as three micro-batches (file
source, availableNow) and written to a temporary directory.
Run in local[2], without Kafka or MinIO.
"""

import os
import shutil
import tempfile
import time
import unittest

from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import (
    TIMESTAMP_FORMAT,
    TIMEZONE,
    TRANSACTION_SCHEMA,
    load_merchants,
    load_transactions,
)
from spark.streaming.silver_contract import (
    SILVER_CHECKPOINT_PATH,
    SILVER_CLEAN_SCHEMA,
)
from spark.streaming.silver_sink import start_silver_sink, to_silver


TESTS_DIR = Path(__file__).resolve().parent
TRANSACTIONS_DIR = TESTS_DIR / "fixtures" / "silver" / "transactions"
MERCHANTS_FILE = (
    TESTS_DIR.parents[1]
    / "batch" / "tests" / "fixtures" / "dataframes" / "merchants.json"
)

# Documented in fixtures/silver/README.md.
EXPECTED_ROWS = 8
EXPECTED_PARTITIONS = {
    ("Casablanca", "2026-11-07"): 3,
    ("Fes", "2026-11-07"): 1,
    ("Rabat", "2026-11-07"): 1,
    ("Fes", "2026-11-08"): 1,
    ("Rabat", "2026-11-08"): 1,
    ("Tanger", "2026-11-08"): 1,
}


def build_spark():
    spark = (
        SparkSession.builder
        .appName("SahlPay-Silver-Sink-Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class TestSilverSinkGuards(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_spark()
        cls.addClassCleanup(cls.spark.stop)

    def test_static_dataframe_rejected(self):
        static = load_transactions(self.spark, str(TRANSACTIONS_DIR))
        with self.assertRaisesRegex(ValueError, "streaming"):
            start_silver_sink(static, available_now=True)

    def test_custom_destination_requires_isolated_checkpoint(self):
        stream = (
            self.spark.readStream.schema(TRANSACTION_SCHEMA)
            .json(str(TRANSACTIONS_DIR))
        )
        with self.assertRaisesRegex(ValueError, "isolated checkpoint"):
            start_silver_sink(
                stream,
                destination_path="/tmp/silver-guard-test/",
                checkpoint_path=SILVER_CHECKPOINT_PATH,
                available_now=True,
            )


class TestSilverSinkWrite(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_spark()
        cls.addClassCleanup(cls.spark.stop)

        root = Path(tempfile.mkdtemp(prefix="silver-sink-"))
        cls.addClassCleanup(shutil.rmtree, root, True)
        source = root / "source"
        source.mkdir()
        cls.destination = root / "data"
        cls.checkpoint = root / "checkpoint"

        # The file source orders files by modification time.
        base = time.time() - 60
        for index, path in enumerate(sorted(TRANSACTIONS_DIR.glob("*.jsonl"))):
            target = source / path.name
            shutil.copyfile(path, target)
            os.utime(target, (base + index, base + index))

        stream = (
            cls.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("timestampFormat", TIMESTAMP_FORMAT)
            .option("timeZone", TIMEZONE)
            .option("mode", "FAILFAST")
            .option("maxFilesPerTrigger", 1)
            .json(str(source))
        )
        merchants = load_merchants(cls.spark, str(MERCHANTS_FILE))

        query = start_silver_sink(
            to_silver(stream, merchants),
            destination_path=str(cls.destination),
            checkpoint_path=str(cls.checkpoint),
            available_now=True,
        )
        if not query.awaitTermination(180):
            query.stop()
            raise TimeoutError("Silver sink query did not terminate.")
        cls.exception = query.exception()

        cls.persisted = (
            cls.spark.read.schema(SILVER_CLEAN_SCHEMA)
            .parquet(str(cls.destination))
            .select(*SILVER_CLEAN_SCHEMA.fieldNames())
        )
        cls.rows = cls.persisted.collect()

    def test_query_succeeded(self):
        self.assertIsNone(self.exception)

    def test_rows_without_duplicates(self):
        keys = [(r.tx_id, r.status) for r in self.rows]
        self.assertEqual(len(keys), EXPECTED_ROWS)
        self.assertEqual(len(set(keys)), EXPECTED_ROWS)

    def test_schema_read_back(self):
        self.assertEqual(self.persisted.schema, SILVER_CLEAN_SCHEMA)

    def test_partition_directories(self):
        found = set()
        for date_dir in self.destination.glob("city=*/event_date=*"):
            self.assertTrue(
                list(date_dir.glob("*.parquet")),
                f"No Parquet file in {date_dir}",
            )
            found.add((
                date_dir.parent.name.split("=", 1)[1],
                date_dir.name.split("=", 1)[1],
            ))
        self.assertEqual(found, set(EXPECTED_PARTITIONS))

    def test_rows_per_partition(self):
        counts = Counter(
            (r.city, r.event_date.isoformat()) for r in self.rows
        )
        self.assertEqual(dict(counts), EXPECTED_PARTITIONS)

    def test_sink_metadata_and_checkpoint(self):
        self.assertTrue((self.destination / "_spark_metadata").is_dir())
        for name in ("offsets", "commits", "state"):
            self.assertTrue(
                (self.checkpoint / name).is_dir(), f"missing {name}/"
            )
        offsets = {p.name for p in (self.checkpoint / "offsets").iterdir()
                   if p.name.isdigit()}
        commits = {p.name for p in (self.checkpoint / "commits").iterdir()
                   if p.name.isdigit()}
        self.assertTrue({"0", "1", "2"} <= offsets)
        self.assertEqual(commits, offsets)


if __name__ == "__main__":
    unittest.main(verbosity=2)
