"""Opt-in US-16 integration: real Kafka -> US-15 parser -> MinIO.

Create the unique topic explicitly before running (one partition, RF1).
All objects and the topic are retained as evidence. Never use production paths.
"""

import json
import os
import re
import time
import unittest

from collections import Counter
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    read_kafka_stream,
)
from spark.streaming.us16_bronze_sink import start_bronze_sink


@unittest.skipUnless(
    os.environ.get("SAHLPAY_RUN_KAFKA_TESTS") == "1",
    "Kafka-to-MinIO integration must be explicitly enabled.",
)
class TestKafkaToBronze(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.run_id = os.environ["SAHLPAY_US16_RUN_ID"]
        if not re.fullmatch(r"[a-f0-9]{32}", cls.run_id):
            raise ValueError("SAHLPAY_US16_RUN_ID must be a UUID hex string.")

        cls.topic = f"sahlpay-us16-test-{cls.run_id}"
        cls.root = f"s3a://lake/tests/us-16/{cls.run_id}/"
        cls.destination = cls.root + "data/"
        cls.checkpoint = cls.root + "checkpoint/"
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US16-KafkaToBronze-Tests")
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
    def make_event(number, **overrides):
        event = {
            "tx_id": f"TX-{number:03d}",
            "type": "P2M",
            "payer_wallet": f"W-{number:03d}",
            "payee_id": "M-001",
            "device_id": f"DEV-{number:03d}",
            "city": "Rabat",
            "channel": "APP",
            "status": "COMPLETED",
            "amount_mad": 150.25,
            "event_time": "2026-12-03T10:00:00Z",
        }
        event.update(overrides)
        return event

    def path(self, uri):
        return self.spark._jvm.org.apache.hadoop.fs.Path(uri)

    def filesystem(self, uri):
        return self.path(uri).getFileSystem(
            self.spark.sparkContext._jsc.hadoopConfiguration()
        )

    def files(self, uri):
        return {
            status.getPath().getName(): status.getLen()
            for status in self.filesystem(uri).listStatus(self.path(uri))
            if status.isFile()
        }

    def read_text(self, uri):
        jvm = self.spark._jvm
        stream = self.filesystem(uri).open(self.path(uri))
        reader = jvm.java.io.BufferedReader(
            jvm.java.io.InputStreamReader(stream, "UTF-8")
        )
        try:
            lines = []
            while True:
                line = reader.readLine()
                if line is None:
                    return "\n".join(lines)
                lines.append(line)
        finally:
            reader.close()

    def assert_fresh_resources(self):
        self.assertFalse(
            self.filesystem(self.root).exists(self.path(self.root)),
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
            partitions = description.partitions()
            self.assertEqual(partitions.size(), 1)
            self.assertEqual(partitions.get(0).partition(), 0)
            self.assertEqual(partitions.get(0).replicas().size(), 1)
        finally:
            admin.close(jvm.java.time.Duration.ofSeconds(5))
        self.assertEqual(self.kafka_snapshot(), [], "Test topic must be empty.")

    def kafka_snapshot(self):
        return (
            self.spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", self.topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "true")
            .load()
            .selectExpr("partition", "offset", "CAST(value AS STRING) AS value")
            .collect()
        )

    def publish(self, events):
        (
            self.spark.createDataFrame(
                [(event["tx_id"], json.dumps(event)) for event in events],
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

    def event_counter(self, events):
        """Independent fixture/physical-JSON oracle, not a stream parser."""
        fields = TRANSACTION_SCHEMA.fieldNames()
        normalized = []
        for event in events:
            self.assertEqual(set(event), set(fields))
            values = dict(event)
            if values["amount_mad"] is not None:
                values["amount_mad"] = Decimal(str(values["amount_mad"]))
            if values["event_time"] is not None:
                timestamp = datetime.fromisoformat(
                    values["event_time"].replace("Z", "+00:00")
                )
                self.assertIsNotNone(timestamp.tzinfo)
                values["event_time"] = int(timestamp.timestamp())
            normalized.append(tuple(values[field] for field in fields))
        return Counter(normalized)

    def run_wave(self, start, end):
        stream = read_kafka_stream(
            self.spark,
            topic=self.topic,
            starting_offsets="earliest",
        )
        transactions = parse_transactions(stream)
        self.assertTrue(transactions.isStreaming)
        self.assertEqual(transactions.schema, TRANSACTION_SCHEMA)
        query = start_bronze_sink(
            transactions,
            destination_path=self.destination,
            checkpoint_path=self.checkpoint,
            available_now=True,
        )
        try:
            self.assertTrue(query.awaitTermination(180), "Query timed out.")
            self.assertIsNone(query.exception())
            self.assertFalse(query.isActive)
            progress = [
                entry for entry in query.recentProgress
                if entry["numInputRows"] > 0
            ]
            self.assertEqual(len(progress), 1)
            batch = progress[0]
            self.assertEqual(batch["numInputRows"], end - start)
            self.assertEqual(len(batch["sources"]), 1)
            source = batch["sources"][0]
            self.assertEqual(source["numInputRows"], end - start)
            start_offsets = source["startOffset"]
            if start == 0 and start_offsets is None:
                # Spark's first progress record has no previous batch offset.
                # Check the persisted Kafka initial offset instead.
                initial = self.read_text(self.checkpoint + "sources/0/0")
                start_offsets = json.loads(initial.splitlines()[-1])
            self.assertEqual(start_offsets, {self.topic: {"0": start}})
            self.assertEqual(source["endOffset"], {self.topic: {"0": end}})
            return {
                "query_id": str(query.id),
                "run_id": str(query.runId),
                "batch_id": batch["batchId"],
                "input_rows": batch["numInputRows"],
                "start_offset": start,
                "end_offset": end,
                "terminated": not query.isActive,
            }
        finally:
            if query.isActive:
                query.stop()

    def assert_persistence(self, expected):
        kafka_rows = self.kafka_snapshot()
        self.assertEqual(len(kafka_rows), len(expected))
        self.assertEqual({row.partition for row in kafka_rows}, {0})
        self.assertEqual(
            sorted(row.offset for row in kafka_rows),
            list(range(len(expected))),
        )
        kafka_events = [
            json.loads(row.value, parse_float=Decimal) for row in kafka_rows
        ]
        expected_counter = self.event_counter(expected)
        self.assertEqual(self.event_counter(kafka_events), expected_counter)

        json_files = {
            name: size for name, size in self.files(self.destination).items()
            if name.endswith(".json")
        }
        self.assertTrue(json_files, "No physical JSON files.")
        self.assertTrue(all(size > 0 for size in json_files.values()))
        physical = []
        for name in sorted(json_files):
            records = self.read_text(self.destination + name).splitlines()
            self.assertTrue(records, "Empty JSON file.")
            physical.extend(json.loads(line, parse_float=Decimal) for line in records)
        self.assertEqual(len(physical), len(expected))
        physical_counter = self.event_counter(physical)
        self.assertEqual(physical_counter, expected_counter)
        self.assertEqual(physical_counter, self.event_counter(kafka_events))

        persisted = (
            self.spark.read.schema(TRANSACTION_SCHEMA)
            .option("timestampFormat", TIMESTAMP_FORMAT)
            .option("timeZone", TIMEZONE)
            .option("mode", "FAILFAST")
            .json(self.destination)
        )
        self.assertEqual(persisted.schema, TRANSACTION_SCHEMA)
        typed_rows = persisted.select(*[
            F.col(field).cast("long").alias(field)
            if field == "event_time" else F.col(field)
            for field in TRANSACTION_SCHEMA.fieldNames()
        ]).collect()
        self.assertEqual(Counter(tuple(row) for row in typed_rows), expected_counter)
        return kafka_rows, physical, json_files

    def assert_checkpoint(self, waves):
        expected_ids = {str(wave["batch_id"]) for wave in waves}
        offsets = {
            name for name in self.files(self.checkpoint + "offsets/")
            if name.isdigit()
        }
        commits = {
            name for name in self.files(self.checkpoint + "commits/")
            if name.isdigit()
        }
        self.assertEqual(offsets, expected_ids)
        self.assertEqual(commits, offsets)
        metadata = json.loads(self.read_text(self.checkpoint + "metadata"))
        self.assertEqual(metadata["id"], waves[0]["query_id"])
        for wave in waves:
            batch_id = str(wave["batch_id"])
            offset_lines = self.read_text(
                self.checkpoint + "offsets/" + batch_id
            ).splitlines()
            self.assertEqual(offset_lines[0], "v1")
            self.assertEqual(len(offset_lines), 3)
            self.assertEqual(
                json.loads(offset_lines[2]),
                {self.topic: {"0": wave["end_offset"]}},
            )
            commit_lines = self.read_text(
                self.checkpoint + "commits/" + batch_id
            ).splitlines()
            self.assertEqual(commit_lines[0], "v1")
            self.assertIsInstance(json.loads(commit_lines[1]), dict)
        return sorted(offsets, key=int)

    def test_two_waves_preserve_all_events_and_resume_checkpoint(self):
        started = time.perf_counter()
        print(f"\nRun ID: {self.run_id}", flush=True)
        print(f"Topic: {self.topic}", flush=True)
        print(f"Data: {self.destination}", flush=True)
        print(f"Checkpoint: {self.checkpoint}", flush=True)
        self.assert_fresh_resources()

        first = [
            self.make_event(1),
            self.make_event(
                2, amount_mad=10.10, city="Casablanca",
                event_time="2026-12-03T11:01:00+01:00",
            ),
            self.make_event(
                3, amount_mad=0.01, city=None, device_id=None,
                event_time="2026-12-03T10:02:00Z",
            ),
        ]
        self.publish(first)
        wave_one = self.run_wave(0, 3)
        _, _, first_files = self.assert_persistence(first)
        self.assert_checkpoint([wave_one])
        print("Wave 1: Kafka=3, Bronze=3, full multiset equality: PASS", flush=True)

        # Publish the duplicate and old event only after wave one's clean stop.
        late = self.make_event(
            5, amount_mad=42.75, event_time="2025-01-01T08:00:00Z"
        )
        second = [
            self.make_event(4, event_time="2026-12-03T10:03:00Z"),
            dict(first[0]),
            late,
        ]
        self.publish(second)
        wave_two = self.run_wave(3, 6)
        kafka_rows, physical, final_files = self.assert_persistence(first + second)
        self.assertEqual(wave_two["query_id"], wave_one["query_id"])
        self.assertNotEqual(wave_two["run_id"], wave_one["run_id"])
        self.assertGreater(wave_two["batch_id"], wave_one["batch_id"])
        self.assertEqual(wave_one["batch_id"], 0)
        self.assertEqual(wave_two["batch_id"], 1)
        self.assertTrue(set(first_files) < set(final_files))
        for name, size in first_files.items():
            self.assertEqual(final_files[name], size)
        ids = Counter(event["tx_id"] for event in physical)
        self.assertEqual(len(ids), 5)
        self.assertEqual(ids["TX-001"], 2)
        self.assertEqual(ids["TX-005"], 1)
        late_offset = [
            row.offset for row in kafka_rows
            if json.loads(row.value)["tx_id"] == "TX-005"
        ]
        self.assertEqual(len(late_offset), 1)
        self.assertGreaterEqual(late_offset[0], 3)
        self.assertLess(late["event_time"], min(e["event_time"] for e in first))
        batches = self.assert_checkpoint([wave_one, wave_two])
        report = {
            "run_id": self.run_id,
            "topic": self.topic,
            "spark_version": self.spark.version,
            "spark_master": self.spark.sparkContext.master,
            "data_path": self.destination,
            "checkpoint_path": self.checkpoint,
            "waves": [wave_one, wave_two],
            "kafka_messages": len(kafka_rows),
            "bronze_rows": len(physical),
            "distinct_tx_ids": len(ids),
            "TX-001_occurrences": ids["TX-001"],
            "late_events": ids["TX-005"],
            "physical_json_keys": TRANSACTION_SCHEMA.fieldNames(),
            "json_files_bytes": final_files,
            "offset_batches": batches,
            "commit_batches": batches,
            "missing": 0,
            "unexpected": 0,
            "elapsed_seconds": round(time.perf_counter() - started, 3),
        }
        print("Wave 2: Kafka=6, Bronze=6, full multiset equality: PASS", flush=True)
        print("Distinct tx_id=5; TX-001=2; late events=1; JSON keys=10", flush=True)
        print(f"Offsets/commits: {batches}; same query.id; clean stops", flush=True)
        print("VALIDATION_RESULT " + json.dumps(report, sort_keys=True), flush=True)
        print("KAFKA-TO-BRONZE VALIDATION PASSED", flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
