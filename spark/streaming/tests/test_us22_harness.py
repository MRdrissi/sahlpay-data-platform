"""ST-22-01: self-check of the fault-tolerance harness on Bronze.

The US-16 Bronze sink (JSON, append, checkpoint) is simple and
already validated: the harness must report exactly what it did.
Needs Kafka and MinIO: run with SAHLPAY_RUN_MINIO_TESTS=1.
"""

import unittest

from pyspark.sql import functions as F

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.tests.fault_tolerance import (
    USE_MINIO,
    Harness,
    build_test_spark,
    with_crash_switch,
)
from spark.streaming.us16_bronze_sink import start_bronze_sink


def make_event(number):
    return {
        "tx_id": f"TX-{9100000000 + number}",
        "type": "P2M",
        "payer_wallet": f"W-{number:05d}",
        "payee_id": "M-001",
        "device_id": f"D-{number:05d}",
        "city": "Rabat",
        "channel": "APP",
        "status": "COMPLETED",
        "amount_mad": 100.0 + number,
        "event_time": "2026-12-19T10:00:00Z",
    }


WAVE_1 = [make_event(n) for n in range(1, 6)]     # offsets 0-4
WAVE_2 = [make_event(n) for n in range(6, 9)]     # offsets 5-7


@unittest.skipUnless(USE_MINIO, "Needs Kafka and MinIO: set SAHLPAY_RUN_MINIO_TESTS=1.")
class TestUS22Harness(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_test_spark("SahlPay-US22-Harness-Tests")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        self.harness = Harness(self.spark, "bronze")
        self.addCleanup(self.harness.cleanup)
        self.harness.create_topic()

        self.data = self.harness.path("bronze")
        self.checkpoint = self.harness.path("checkpoint")

    def start_bronze(self):
        """Kafka -> crash switch -> parser -> Bronze, availableNow."""

        kafka = read_kafka_stream(
            self.spark,
            topic=self.harness.topic,
            starting_offsets="earliest",
        )
        transactions = parse_transactions(
            with_crash_switch(kafka, self.harness.crash_switch)
        )
        return start_bronze_sink(
            transactions,
            destination_path=self.data,
            checkpoint_path=self.checkpoint,
            available_now=True,
        )

    def run_bronze(self):
        query = self.start_bronze()
        query.awaitTermination()

    def bronze_tx_ids(self):
        return [
            row["tx_id"]
            for row in self.spark.read.schema(TRANSACTION_SCHEMA)
            .json(self.data).select("tx_id").collect()
        ]

    def test_isolated_topic_starts_empty(self):
        self.assertTrue(self.harness.topic_exists())
        self.assertEqual(self.harness.topic_partitions(), 1)
        self.assertEqual(self.harness.end_offsets(), {})
        self.assertTrue(self.harness.topic.startswith("sahlpay-us22-bronze-"))
        self.assertIn("/_tests/us22/", self.harness.root)

    def test_checkpoint_offsets_equal_published_offsets(self):
        published = self.harness.publish(WAVE_1)
        self.assertEqual(published, {"0": 5})

        self.run_bronze()

        cp = self.checkpoint
        self.assertEqual(self.harness.offset_batches(cp), [0])
        self.assertEqual(self.harness.commit_batches(cp), [0])
        self.assertEqual(self.harness.kafka_offsets(cp, 0), published)
        self.assertEqual(
            self.harness.source_start(cp), {self.harness.topic: {"0": 0}}
        )

        published = self.harness.publish(WAVE_2)
        self.assertEqual(published, {"0": 8})

        self.run_bronze()

        self.assertEqual(self.harness.commit_batches(cp), [0, 1])
        self.assertEqual(self.harness.kafka_offsets(cp, 1), published)
        self.assertEqual(len(self.bronze_tx_ids()), 8)

    def test_crash_leaves_batch_uncommitted_then_replays_once(self):
        cp = self.checkpoint

        self.harness.publish(WAVE_1)
        self.run_bronze()

        # Failure during batch 1: planned, never committed.
        self.harness.arm_crash()
        published = self.harness.publish(WAVE_2)
        self.harness.run_until_crash(self.start_bronze())

        self.assertEqual(self.harness.offset_batches(cp), [0, 1])
        self.assertEqual(self.harness.commit_batches(cp), [0])
        self.assertEqual(self.harness.uncommitted_batches(cp), [1])
        self.assertEqual(len(self.bronze_tx_ids()), 5)

        # Restart with the same checkpoint: batch 1 is replayed.
        self.harness.disarm_crash()
        self.run_bronze()

        self.assertEqual(self.harness.commit_batches(cp), [0, 1])
        self.assertEqual(self.harness.uncommitted_batches(cp), [])
        self.assertEqual(self.harness.kafka_offsets(cp, 1), published)

        tx_ids = self.bronze_tx_ids()
        self.assertEqual(len(tx_ids), 8, "no loss")
        self.assertEqual(len(set(tx_ids)), 8, "no duplicate")

    def test_cleanup_removes_topic_and_paths(self):
        harness = Harness(self.spark, "cleanup")
        harness.create_topic()
        harness.publish(WAVE_1)
        (
            self.spark.range(1).withColumn("x", F.lit(1))
            .write.json(harness.path("data"))
        )
        self.assertTrue(harness.exists(harness.root))

        harness.cleanup()

        self.assertFalse(harness.topic_exists())
        self.assertFalse(harness.exists(harness.root))


if __name__ == "__main__":
    unittest.main(verbosity=2)
