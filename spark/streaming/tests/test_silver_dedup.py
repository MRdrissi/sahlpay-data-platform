"""ST-19-02: Tests of validation and deduplication for Silver streaming.

Static mode loads the three fixture files at once. Streaming mode
plays them as three micro-batches (file source, maxFilesPerTrigger=1,
availableNow). Run in local[2], without Kafka or MinIO.
"""

import os
import shutil
import tempfile
import time
import unittest

from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import (
    TIMESTAMP_FORMAT,
    TIMEZONE,
    TRANSACTION_SCHEMA,
    load_transactions,
)
from spark.streaming.silver_contract import DEDUP_KEY
from spark.streaming.silver_dedup import validate_and_deduplicate


TRANSACTIONS_DIR = (
    Path(__file__).resolve().parent / "fixtures" / "silver" / "transactions"
)

# Expected results, documented in fixtures/silver/README.md.
INVALID_IDS = {
    "TX-0000000105",
    "TX-0000000106",
    "TX-0000000107",
    "TX-0000000108",
    "TX-0000000109",
}
EXPECTED_KEYS = {
    ("TX-0000000101", "COMPLETED"),
    ("TX-0000000102", "COMPLETED"),
    ("TX-0000000103", "COMPLETED"),
    ("TX-0000000104", "AUTHORIZED"),
    ("TX-0000000104", "COMPLETED"),
    ("TX-0000000110", "COMPLETED"),
    ("TX-0000000111", "COMPLETED"),
    ("TX-0000000112", "INITIATED"),
}
EXPECTED_BATCH_KEYS = {
    0: {
        ("TX-0000000101", "COMPLETED"),
        ("TX-0000000102", "COMPLETED"),
        ("TX-0000000103", "COMPLETED"),
        ("TX-0000000104", "AUTHORIZED"),
        ("TX-0000000104", "COMPLETED"),
    },
    1: {
        ("TX-0000000110", "COMPLETED"),
        ("TX-0000000111", "COMPLETED"),
    },
    2: {
        ("TX-0000000112", "INITIATED"),
    },
}
# Watermark used while running each batch (set at the end of the previous one).
EXPECTED_WATERMARK = {
    1: "2026-11-07T23:39:00.000Z",
    2: "2026-11-08T00:15:00.000Z",
}
# Batch 2 replays TX-0000000104 AUTHORIZED (23:53) while W = 00:15:
# its key is still in state, so it is removed as a duplicate, not as
# late. The 5 keys of batch 0 are evicted only at the end of batch 2.
EXPECTED_STATE = {
    # batch: (numRowsUpdated, numRowsRemoved, numRowsDroppedByWatermark)
    0: (5, 0, 0),
    1: (2, 0, 0),
    2: (1, 5, 0),
}


def keys(rows):
    return [(row.tx_id, row.status) for row in rows]


class TestSilverDedupStatic(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Silver-Dedup-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        raw = load_transactions(cls.spark, str(TRANSACTIONS_DIR))
        cls.result = validate_and_deduplicate(raw)
        cls.rows = cls.result.collect()

    def test_one_row_per_key(self):
        found = keys(self.rows)
        self.assertEqual(len(found), len(set(found)))
        self.assertEqual(set(found), EXPECTED_KEYS)

    def test_invalid_records_excluded(self):
        self.assertFalse({r.tx_id for r in self.rows} & INVALID_IDS)

    def test_same_tx_with_two_statuses_kept(self):
        statuses = {
            r.status for r in self.rows if r.tx_id == "TX-0000000104"
        }
        self.assertEqual(statuses, {"AUTHORIZED", "COMPLETED"})

    def test_schema_unchanged(self):
        self.assertFalse(self.result.isStreaming)
        self.assertEqual(self.result.schema, TRANSACTION_SCHEMA)

    def test_missing_column_rejected(self):
        raw = load_transactions(self.spark, str(TRANSACTIONS_DIR))
        with self.assertRaisesRegex(ValueError, "event_time"):
            validate_and_deduplicate(raw.drop("event_time"))


class TestSilverDedupStreaming(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Silver-Dedup-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        root = Path(tempfile.mkdtemp(prefix="silver-dedup-"))
        cls.addClassCleanup(shutil.rmtree, root, True)
        source = root / "source"
        source.mkdir()

        # The file source orders files by modification time:
        # set it explicitly so that 01, 02, 03 are played in order.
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
        cls.result = validate_and_deduplicate(stream)

        cls.batches = {}

        def capture(batch_df, batch_id):
            cls.batches[int(batch_id)] = keys(batch_df.collect())

        query = (
            cls.result.writeStream
            .outputMode("append")
            .foreachBatch(capture)
            .option("checkpointLocation", str(root / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        if not query.awaitTermination(180):
            query.stop()
            raise TimeoutError("Silver dedup query did not terminate.")
        cls.progress = {p["batchId"]: p for p in query.recentProgress}

    def test_result_is_streaming(self):
        self.assertTrue(self.result.isStreaming)

    def test_rows_per_micro_batch(self):
        # A trailing no-data batch may run to advance the watermark.
        non_empty = {b: set(k) for b, k in self.batches.items() if k}
        self.assertEqual(non_empty, EXPECTED_BATCH_KEYS)

    def test_one_row_per_key_overall(self):
        found = [k for rows in self.batches.values() for k in rows]
        self.assertEqual(len(found), len(set(found)))
        self.assertEqual(set(found), EXPECTED_KEYS)

    def test_watermark_progression(self):
        for batch_id, expected in EXPECTED_WATERMARK.items():
            watermark = self.progress[batch_id]["eventTime"]["watermark"]
            self.assertEqual(watermark, expected, f"batch {batch_id}")

    def test_deduplication_state(self):
        for batch_id, expected in EXPECTED_STATE.items():
            (op,) = self.progress[batch_id]["stateOperators"]
            measured = (
                op["numRowsUpdated"],
                op["numRowsRemoved"],
                op["numRowsDroppedByWatermark"],
            )
            self.assertEqual(measured, expected, f"batch {batch_id}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
