"""ST-22-04: what breaks exactly-once, each case proved by a test.

    checkpoint deleted        -> duplicates (earliest) or loss (latest)
    Kafka retention exceeded  -> the query stops (failOnDataLoss=true),
                                 or silently loses data (false)
    incompatible query change -> the stored state is rejected
    non-idempotent sink       -> a replayed batch is written twice;
                                 Delta txnAppId/txnVersion prevents it

Needs Kafka and MinIO: run with SAHLPAY_RUN_MINIO_TESTS=1.
"""

import re
import unittest

from pathlib import Path

from pyspark.sql import functions as F

from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    read_kafka_stream,
)
from spark.streaming.run_us21_gold import read_silver_stream
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.tests.fault_tolerance import (
    USE_MINIO,
    Harness,
    build_test_spark,
)
from spark.streaming.tests.test_us20_tumbling import write_jsonl
from spark.streaming.tests.test_us21_gold_pipeline import SILVER_BATCHES
from spark.streaming.tests.test_us22_harness import WAVE_1, WAVE_2
from spark.streaming.us20_tumbling import aggregate_city_tumbling
from spark.streaming.us21_gold_delta import start_gold_delta_sink


WAVE_1_IDS = {e["tx_id"] for e in WAVE_1}
WAVE_2_IDS = {e["tx_id"] for e in WAVE_2}


@unittest.skipUnless(USE_MINIO, "Needs Kafka and MinIO: set SAHLPAY_RUN_MINIO_TESTS=1.")
class TestUS22ExactlyOnceLimits(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_test_spark("SahlPay-US22-Limits-Tests")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        self.harness = Harness(self.spark, "limits")
        self.addCleanup(self.harness.cleanup)
        self.harness.create_topic()

        self.table = self.harness.path("table")
        self.checkpoint = self.harness.path("checkpoint")

    # Kafka -> parser -> Delta (append), stateless.

    def run_to_delta(self, starting_offsets="earliest"):
        kafka = read_kafka_stream(
            self.spark,
            topic=self.harness.topic,
            starting_offsets=starting_offsets,
        )
        query = start_gold_delta_sink(
            parse_transactions(kafka),
            self.table,
            self.checkpoint,
            available_now=True,
        )
        query.awaitTermination()

    def delta_ids(self, path=None):
        return [
            row["tx_id"]
            for row in self.spark.read.format("delta")
            .load(path or self.table).select("tx_id").collect()
        ]

    def delete_kafka_records_before(self, offset):
        """Same effect as the retention deleting old messages."""

        jvm = self.harness.jvm
        gateway = self.spark.sparkContext._gateway

        partition = jvm.org.apache.kafka.common.TopicPartition(
            self.harness.topic, 0
        )

        # Py4J does not resolve this static factory directly: call
        # RecordsToDelete.beforeOffset(long) by reflection, through
        # the class loader that holds the Kafka jars.
        loader = jvm.org.apache.spark.util.Utils.getContextOrSparkClassLoader()
        records_class = jvm.java.lang.Class.forName(
            "org.apache.kafka.clients.admin.RecordsToDelete", True, loader
        )
        parameter_types = gateway.new_array(jvm.java.lang.Class, 1)
        parameter_types[0] = jvm.java.lang.Long.TYPE
        arguments = gateway.new_array(jvm.java.lang.Object, 1)
        arguments[0] = jvm.java.lang.Long.valueOf(offset)
        records = records_class.getMethod(
            "beforeOffset", parameter_types
        ).invoke(None, arguments)

        request = jvm.java.util.HashMap()
        request.put(partition, records)

        admin = self.harness.admin()
        try:
            self.harness._wait(admin.deleteRecords(request).all())
        finally:
            admin.close(jvm.java.time.Duration.ofSeconds(5))

    # 1. Checkpoint deleted.

    def test_deleted_checkpoint_with_earliest_duplicates(self):
        self.harness.publish(WAVE_1)
        self.run_to_delta()

        self.harness.delete(self.checkpoint)
        self.harness.publish(WAVE_2)
        self.run_to_delta(starting_offsets="earliest")

        ids = self.delta_ids()
        # New queryId: Delta cannot recognise the replayed batches.
        self.assertEqual(len(ids), 5 + 5 + 3)
        self.assertEqual(set(ids), WAVE_1_IDS | WAVE_2_IDS)
        self.assertGreater(len(ids), len(set(ids)), "duplicates")

    def test_deleted_checkpoint_with_latest_loses_data(self):
        self.harness.publish(WAVE_1)
        self.run_to_delta()

        self.harness.delete(self.checkpoint)
        self.harness.publish(WAVE_2)              # while stopped
        self.run_to_delta(starting_offsets="latest")

        ids = set(self.delta_ids())
        self.assertEqual(ids, WAVE_1_IDS)
        self.assertFalse(ids & WAVE_2_IDS, "WAVE_2 lost")

    # 2. Kafka retention exceeded.

    def test_retention_exceeded_stops_the_query(self):
        self.harness.publish(WAVE_1)              # offsets 0-4
        self.run_to_delta()

        self.harness.publish(WAVE_2)              # offsets 5-7, unread
        self.delete_kafka_records_before(7)       # 5 and 6 disappear

        with self.assertRaises(Exception) as context:
            self.run_to_delta()

        # failOnDataLoss=true (default): fail rather than lose.
        self.assertRegex(str(context.exception), re.compile("lost|loss", re.I))
        self.assertEqual(set(self.delta_ids()), WAVE_1_IDS)

    def test_retention_exceeded_without_fail_on_data_loss_loses(self):
        self.harness.publish(WAVE_1)
        self.run_to_delta()

        self.harness.publish(WAVE_2)
        self.delete_kafka_records_before(7)

        kafka = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", self.harness.topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        query = start_gold_delta_sink(
            parse_transactions(kafka),
            self.table,
            self.checkpoint,
            available_now=True,
        )
        query.awaitTermination()

        # The query goes on, two events are silently lost.
        ids = set(self.delta_ids())
        self.assertEqual(ids, WAVE_1_IDS | {WAVE_2[-1]["tx_id"]})
        self.assertEqual(len((WAVE_1_IDS | WAVE_2_IDS) - ids), 2)

    # 3. Incompatible query change.

    def test_incompatible_query_change_is_rejected(self):
        silver = Path(self.harness.local) / "silver"
        silver.mkdir()

        def publish(index, rows):
            jsonl = Path(self.harness.local) / f"batch-{index}.jsonl"
            staging = Path(self.harness.local) / f"staging-{index}"
            write_jsonl(jsonl, rows)
            (
                self.spark.read.schema(SILVER_CLEAN_SCHEMA).json(str(jsonl))
                .coalesce(1).write.parquet(str(staging))
            )
            next(staging.glob("part-*.parquet")).replace(
                silver / f"batch-{index:02d}.parquet"
            )

        def stream():
            return read_silver_stream(
                self.spark, str(silver), max_files_per_trigger=1
            )

        publish(1, SILVER_BATCHES[0])
        start_gold_delta_sink(
            aggregate_city_tumbling(stream()),
            self.table,
            self.checkpoint,
            available_now=True,
        ).awaitTermination()

        # Same checkpoint, other grouping keys: the window state
        # stored for (window, city) cannot serve (window, city, status).
        publish(2, SILVER_BATCHES[1])
        changed = (
            stream()
            .withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "10 minutes"), "city", "status")
            .count()
        )

        with self.assertRaises(Exception) as context:
            start_gold_delta_sink(
                changed,
                self.harness.path("changed_table"),
                self.checkpoint,
                available_now=True,
            ).awaitTermination()

        self.assertRegex(
            str(context.exception), re.compile("schema|state", re.I)
        )

    # 4. Non-idempotent sink.

    def replay_last_batch(self, write_batch):
        """Run a foreachBatch query, then replay its batch once.

        Deleting commits/0 reproduces a failure after the write
        and before the checkpoint commit.
        """

        def run():
            kafka = read_kafka_stream(
                self.spark,
                topic=self.harness.topic,
                starting_offsets="earliest",
            )
            (
                parse_transactions(kafka).writeStream
                .foreachBatch(write_batch)
                .option("checkpointLocation", self.checkpoint)
                .trigger(availableNow=True)
                .start()
                .awaitTermination()
            )

        run()
        self.harness.delete(self.checkpoint + "commits/0")
        run()                                     # batch 0 replayed

    def test_naive_foreach_batch_writes_replayed_batch_twice(self):
        self.harness.publish(WAVE_1)
        path = self.harness.path("naive")

        def write_batch(batch_df, batch_id):
            batch_df.write.format("delta").mode("append").save(path)

        self.replay_last_batch(write_batch)

        ids = self.delta_ids(path)
        self.assertEqual(len(ids), 2 * len(WAVE_1), "written twice")

    def test_idempotent_foreach_batch_writes_replayed_batch_once(self):
        self.harness.publish(WAVE_1)
        path = self.harness.path("idempotent")

        def write_batch(batch_df, batch_id):
            (
                batch_df.write.format("delta")
                .option("txnAppId", "sahlpay-us22-idempotent")
                .option("txnVersion", batch_id)
                .mode("append")
                .save(path)
            )

        self.replay_last_batch(write_batch)

        ids = self.delta_ids(path)
        self.assertEqual(sorted(ids), sorted(WAVE_1_IDS), "written once")


if __name__ == "__main__":
    unittest.main(verbosity=2)
