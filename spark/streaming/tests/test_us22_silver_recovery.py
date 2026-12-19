"""ST-22-02: recovery of the Silver query (US-19).

Real Silver chain on an isolated topic and isolated paths:
    Kafka -> crash switch -> parse_transactions -> to_silver
          -> start_silver_sink (Parquet, partitioned, checkpoint)

After every kind of stop, Silver must hold each expected
(tx_id, status) exactly once. Needs Kafka and MinIO: run with
SAHLPAY_RUN_MINIO_TESTS=1.
"""

import unittest

from pathlib import Path

from spark.batch.dataframe_loader import load_merchants
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.silver_sink import start_silver_sink, to_silver
from spark.streaming.tests.fault_tolerance import (
    USE_MINIO,
    Harness,
    build_test_spark,
    with_crash_switch,
)


MERCHANTS_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "batch" / "tests" / "fixtures" / "dataframes" / "merchants.json"
)


def make_event(number, status="COMPLETED"):
    """Valid P2M event (US-12 rules), known fixture merchant."""

    return {
        "tx_id": f"TX-{9200000000 + number}",
        "type": "P2M",
        "payer_wallet": f"W-{number:05d}",
        "payee_id": f"M-00{1 + number % 4}",
        "device_id": f"D-{number:05d}",
        "city": "Rabat",
        "channel": "APP",
        "status": status,
        "amount_mad": 100.0 + number,
        # Same minute: every key stays in the 15-minute
        # deduplication state for the whole test.
        "event_time": f"2026-12-19T10:00:{number:02d}Z",
    }


WAVE_1 = [make_event(n) for n in range(1, 6)]            # 5 keys
WAVE_2 = [make_event(n) for n in range(6, 9)]            # 3 new keys
EXPECTED_KEYS = {(e["tx_id"], e["status"]) for e in WAVE_1 + WAVE_2}


@unittest.skipUnless(USE_MINIO, "Needs Kafka and MinIO: set SAHLPAY_RUN_MINIO_TESTS=1.")
class TestUS22SilverRecovery(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_test_spark("SahlPay-US22-SilverRecovery-Tests")
        cls.addClassCleanup(cls.spark.stop)
        cls.merchants = load_merchants(cls.spark, str(MERCHANTS_FIXTURE)).cache()

    def setUp(self):
        self.harness = Harness(self.spark, "silver")
        self.addCleanup(self.harness.cleanup)
        self.harness.create_topic()

        self.data = self.harness.path("silver")
        self.checkpoint = self.harness.path("checkpoint")

    # Silver query on the isolated topic.

    def start_silver(self, starting_offsets="earliest", available_now=True):
        kafka = read_kafka_stream(
            self.spark,
            topic=self.harness.topic,
            starting_offsets=starting_offsets,
        )
        silver = to_silver(
            parse_transactions(
                with_crash_switch(kafka, self.harness.crash_switch)
            ),
            self.merchants,
        )
        return start_silver_sink(
            silver,
            destination_path=self.data,
            checkpoint_path=self.checkpoint,
            processing_time="1 second",
            available_now=available_now,
        )

    def run_silver(self, **options):
        query = self.start_silver(**options)
        query.awaitTermination()

    def silver_keys(self):
        """(tx_id, status) of every committed Silver row."""

        return [
            (row["tx_id"], row["status"])
            for row in self.spark.read.schema(SILVER_CLEAN_SCHEMA)
            .parquet(self.data).select("tx_id", "status").collect()
        ]

    def assert_exactly_once(self, expected_keys):
        keys = self.silver_keys()
        self.assertEqual(set(keys), expected_keys, "no loss")
        self.assertEqual(len(keys), len(set(keys)), "no duplicate")

    def metadata_batches(self):
        """Batches committed in the Parquet sink log (_spark_metadata)."""

        return sorted(
            int(name)
            for name in self.harness.list_names(self.data + "_spark_metadata/")
            if name.isdigit()
        )

    def committed_offsets(self):
        cp = self.checkpoint
        return {
            batch: self.harness.kafka_offsets(cp, batch)
            for batch in self.harness.commit_batches(cp)
        }

    # Scenarios.

    def test_normal_stop_then_restart(self):
        published_1 = self.harness.publish(WAVE_1)

        query = self.start_silver(available_now=False)
        query.processAllAvailable()
        query.stop()                                  # normal stop

        before = self.committed_offsets()
        last_before = max(before)
        self.assertEqual(before[last_before], published_1)
        self.assert_exactly_once({(e["tx_id"], e["status"]) for e in WAVE_1})

        published_2 = self.harness.publish(WAVE_2)

        query = self.start_silver(available_now=False)
        query.processAllAvailable()
        query.stop()

        after = self.committed_offsets()

        # Batches already committed are untouched, new batches start
        # from the last committed offsets and reach the new end.
        for batch, offsets in before.items():
            self.assertEqual(after[batch], offsets)
        for batch in [b for b in after if b > last_before]:
            self.assertGreaterEqual(int(after[batch]["0"]), int(published_1["0"]))
        self.assertEqual(after[max(after)], published_2)

        self.assert_exactly_once(EXPECTED_KEYS)

    def test_crash_during_batch_then_restart(self):
        cp = self.checkpoint

        self.harness.publish(WAVE_1)
        self.run_silver()

        self.harness.arm_crash()
        published_2 = self.harness.publish(WAVE_2)
        self.harness.run_until_crash(self.start_silver())

        # The crashed batch is planned (offsets/N) but not committed.
        crashed = self.harness.uncommitted_batches(cp)
        self.assertEqual(len(crashed), 1)
        crashed = crashed[0]
        planned = self.harness.kafka_offsets(cp, crashed)
        self.assertEqual(planned, published_2)
        self.assertNotIn(crashed, self.metadata_batches())
        self.assert_exactly_once({(e["tx_id"], e["status"]) for e in WAVE_1})

        self.harness.disarm_crash()
        self.run_silver()

        # Replayed with the same offsets, committed once.
        self.assertEqual(self.harness.uncommitted_batches(cp), [])
        self.assertEqual(self.harness.kafka_offsets(cp, crashed), planned)
        self.assertEqual(self.metadata_batches().count(crashed), 1)
        self.assert_exactly_once(EXPECTED_KEYS)

    def test_starting_offsets_ignored_on_restart(self):
        self.harness.publish(WAVE_1)
        self.run_silver(starting_offsets="earliest")

        # Published while the query is stopped.
        self.harness.publish(WAVE_2)

        # "latest" would skip WAVE_2 on a first start: the checkpoint
        # wins, so nothing is lost.
        self.run_silver(starting_offsets="latest")

        self.assertEqual(
            self.harness.source_start(self.checkpoint),
            {self.harness.topic: {"0": 0}},
        )
        self.assert_exactly_once(EXPECTED_KEYS)

    def test_replayed_kafka_duplicates_across_a_crash(self):
        # Exact copies inside the first wave (as the producer does).
        self.harness.publish(WAVE_1 + WAVE_1[:2])
        self.run_silver()
        self.assert_exactly_once({(e["tx_id"], e["status"]) for e in WAVE_1})

        # Already processed events published again, plus new ones,
        # with a failure during the batch.
        self.harness.arm_crash()
        self.harness.publish(WAVE_1[2:] + WAVE_2)
        self.harness.run_until_crash(self.start_silver())

        self.harness.disarm_crash()
        self.run_silver()

        # The deduplication state was restored from the checkpoint.
        self.assert_exactly_once(EXPECTED_KEYS)
        self.assertTrue(
            self.harness.list_names(self.checkpoint + "state/"),
            "deduplication state stored in the checkpoint",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
