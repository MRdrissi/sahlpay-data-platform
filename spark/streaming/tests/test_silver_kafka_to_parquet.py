"""ST-19-04: Opt-in integration, real Kafka -> Silver Parquet in MinIO.

Create the unique topic explicitly before running (one partition, RF1).
The three fixture files are published as three waves; each wave is
processed by a new availableNow query resuming from the checkpoint.
The topic and the MinIO objects are kept as evidence.
Never uses the production paths.
"""

import os
import re
import unittest

from collections import Counter

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TIMEZONE, load_merchants
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    read_kafka_stream,
)
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.silver_sink import start_silver_sink, to_silver
from spark.streaming.tests.test_silver_sink import (
    EXPECTED_PARTITIONS,
    EXPECTED_ROWS,
    MERCHANTS_FILE,
    TRANSACTIONS_DIR,
)


# Cumulative Silver rows after each wave (fixtures/silver/README.md).
EXPECTED_ROWS_AFTER_WAVE = [5, 7, EXPECTED_ROWS]


@unittest.skipUnless(
    os.environ.get("SAHLPAY_RUN_KAFKA_TESTS") == "1",
    "Kafka-to-MinIO integration must be explicitly enabled.",
)
class TestSilverKafkaToParquet(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.run_id = os.environ["SAHLPAY_SILVER_RUN_ID"]
        if not re.fullmatch(r"[a-f0-9]{32}", cls.run_id):
            raise ValueError("SAHLPAY_SILVER_RUN_ID must be a UUID hex string.")

        cls.topic = f"sahlpay-silver-test-{cls.run_id}"
        cls.root = f"s3a://lake/tests/silver/{cls.run_id}/"
        cls.destination = cls.root + "data/"
        cls.checkpoint = cls.root + "checkpoint/"
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Silver-KafkaToParquet-Tests")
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

    # --- MinIO helpers (Hadoop FileSystem, as in US-16) -----------------

    def path(self, uri):
        return self.spark._jvm.org.apache.hadoop.fs.Path(uri)

    def filesystem(self, uri):
        return self.path(uri).getFileSystem(
            self.spark.sparkContext._jsc.hadoopConfiguration()
        )

    def exists(self, uri):
        return self.filesystem(uri).exists(self.path(uri))

    def children(self, uri, directories):
        return {
            status.getPath().getName()
            for status in self.filesystem(uri).listStatus(self.path(uri))
            if status.isDirectory() == directories
        }

    # --- Kafka helpers ---------------------------------------------------

    def assert_fresh_resources(self):
        self.assertFalse(
            self.exists(self.root),
            "Test prefix already exists; generate a new UUID.",
        )
        jvm = self.spark._jvm
        properties = jvm.java.util.Properties()
        properties.setProperty("bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        properties.setProperty("default.api.timeout.ms", "30000")
        admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(
            properties
        )
        try:
            topics = jvm.java.util.Collections.singletonList(self.topic)
            description = (
                admin.describeTopics(topics).allTopicNames()
                .get(30, jvm.java.util.concurrent.TimeUnit.SECONDS)
                .get(self.topic)
            )
            self.assertEqual(description.partitions().size(), 1)
        finally:
            admin.close(jvm.java.time.Duration.ofSeconds(5))

        snapshot = (
            self.spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", self.topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )
        self.assertEqual(snapshot.count(), 0, "Test topic must be empty.")

    def publish(self, lines):
        (
            self.spark.createDataFrame(
                [(str(i), line) for i, line in enumerate(lines)],
                "key string, value string",
            )
            .coalesce(1)
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", self.topic)
            .option("kafka.acks", "all")
            .option("kafka.enable.idempotence", "true")
            .save()
        )

    def run_wave(self, merchants):
        stream = read_kafka_stream(
            self.spark, topic=self.topic, starting_offsets="earliest"
        )
        query = start_silver_sink(
            to_silver(parse_transactions(stream), merchants),
            destination_path=self.destination,
            checkpoint_path=self.checkpoint,
            available_now=True,
        )
        try:
            self.assertTrue(query.awaitTermination(180), "Query timed out.")
            self.assertIsNone(query.exception())
            return str(query.id), list(query.recentProgress)
        finally:
            if query.isActive:
                query.stop()

    def silver_rows(self):
        return (
            self.spark.read.schema(SILVER_CLEAN_SCHEMA)
            .parquet(self.destination)
            .select(*SILVER_CLEAN_SCHEMA.fieldNames())
            .collect()
        )

    # --- Test ------------------------------------------------------------

    def test_three_waves_write_deduplicated_partitioned_silver(self):
        print(f"\nRun ID     : {self.run_id}", flush=True)
        print(f"Topic      : {self.topic}", flush=True)
        print(f"Data       : {self.destination}", flush=True)
        print(f"Checkpoint : {self.checkpoint}", flush=True)
        self.assert_fresh_resources()

        merchants = load_merchants(self.spark, str(MERCHANTS_FILE)).cache()
        files = sorted(TRANSACTIONS_DIR.glob("*.jsonl"))
        self.assertEqual(len(files), len(EXPECTED_ROWS_AFTER_WAVE))

        query_ids = set()
        for wave, (path, expected) in enumerate(
                zip(files, EXPECTED_ROWS_AFTER_WAVE), start=1):
            lines = [l for l in path.read_text().splitlines() if l.strip()]
            self.publish(lines)
            query_id, progress = self.run_wave(merchants)
            query_ids.add(query_id)

            rows = self.silver_rows()
            print(
                f"Wave {wave}: published {len(lines)}, "
                f"Silver rows {len(rows)}",
                flush=True,
            )
            for p in progress:
                (state,) = p["stateOperators"]
                print(
                    f"  batch {p['batchId']}: in {p['numInputRows']}, "
                    f"written {state['numRowsUpdated']}, "
                    f"late {state['numRowsDroppedByWatermark']}, "
                    f"evicted {state['numRowsRemoved']}, "
                    f"watermark {p['eventTime'].get('watermark')}",
                    flush=True,
                )
            self.assertEqual(len(rows), expected, f"wave {wave}")

        # Same query resumed from the checkpoint at each wave.
        self.assertEqual(len(query_ids), 1)

        rows = self.silver_rows()
        keys = Counter((r.tx_id, r.status) for r in rows)
        self.assertEqual(max(keys.values()), 1, "Duplicate (tx_id, status).")
        self.assertEqual(len(rows), EXPECTED_ROWS)
        self.assertEqual(
            dict(Counter((r.city, r.event_date.isoformat()) for r in rows)),
            EXPECTED_PARTITIONS,
        )

        # Physical layout in MinIO.
        found = set()
        for city in self.children(self.destination, directories=True):
            if not city.startswith("city="):
                continue
            for day in self.children(self.destination + city, directories=True):
                files_in = self.children(
                    f"{self.destination}{city}/{day}", directories=False
                )
                self.assertTrue(
                    any(f.endswith(".parquet") for f in files_in)
                )
                found.add((city.split("=", 1)[1], day.split("=", 1)[1]))
        self.assertEqual(found, set(EXPECTED_PARTITIONS))
        print(f"Partitions : {sorted(found)}", flush=True)

        self.assertTrue(self.exists(self.destination + "_spark_metadata"))
        checkpoint_dirs = self.children(self.checkpoint, directories=True)
        self.assertTrue({"offsets", "commits", "state"} <= checkpoint_dirs)
        offsets = {
            n for n in self.children(self.checkpoint + "offsets", False)
            if n.isdigit()
        }
        commits = {
            n for n in self.children(self.checkpoint + "commits", False)
            if n.isdigit()
        }
        self.assertEqual(commits, offsets)
        print(f"Offsets/commits : {sorted(offsets, key=int)}", flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
