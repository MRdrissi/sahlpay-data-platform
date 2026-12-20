"""ST-32-03 / ST-32-04: opt-in end-to-end test, backend API -> Kafka -> Spark.

Before running:
1. create an empty topic sahlpay-backend-flow-<runId> (1 partition);
2. restart the backend on it: BACKEND_KAFKA_TOPIC=<topic> docker compose up -d backend.

The scenario creates transactions and status changes through the REST API
(http://backend:8000), then checks that:
- read_kafka_stream + parse_transactions (FAILFAST) read exactly the
  expected events (ST-32-03);
- the merchants export is read by load_merchants: 300 rows (ST-32-03);
- the Silver pipeline (US-19) writes them, enriched for P2M, and a
  replayed event is not duplicated (ST-32-04).
Topic and MinIO objects (s3a://lake/tests/backend/<runId>/) are kept.
"""

import json
import os
import re
import unittest
import urllib.request

from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TIMEZONE, load_merchants
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    read_kafka_stream,
)
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.silver_sink import start_silver_sink, to_silver


BACKEND_URL = os.environ.get("SAHLPAY_BACKEND_URL", "http://backend:8000")

# (type, payee, statuses after INITIATED): 6 transactions, 15 events.
SCENARIO = [
    ("P2M", "M-001", ["AUTHORIZED", "COMPLETED"]),
    ("P2M", "M-002", ["AUTHORIZED", "COMPLETED", "REVERSED"]),
    ("P2M", "M-003", ["REJECTED"]),
    ("P2P", "W-20001", ["AUTHORIZED", "REJECTED"]),
    ("P2P", "W-20002", []),
    ("P2M", "M-150", ["AUTHORIZED"]),
]


def call(method, path, body=None):
    request = urllib.request.Request(
        BACKEND_URL + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())


@unittest.skipUnless(
    os.environ.get("SAHLPAY_RUN_BACKEND_TESTS") == "1",
    "Backend end-to-end test must be explicitly enabled.",
)
class TestBackendToSpark(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.run_id = os.environ["SAHLPAY_BACKEND_RUN_ID"]
        if not re.fullmatch(r"[a-f0-9]{32}", cls.run_id):
            raise ValueError("SAHLPAY_BACKEND_RUN_ID must be a UUID hex string.")

        cls.topic = f"sahlpay-backend-flow-{cls.run_id}"
        cls.root = f"s3a://lake/tests/backend/{cls.run_id}/"
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Backend-EndToEnd-Tests")
            .config("spark.sql.session.timeZone", TIMEZONE)
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
            .config(
                "spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"]
            )
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        health = call("GET", "/health")
        print(f"\nBackend health : {health}", flush=True)
        if health["status"] != "ok" or health["topic"] != cls.topic:
            raise RuntimeError(
                f"Restart the backend on {cls.topic} "
                "(BACKEND_KAFKA_TOPIC) before running this test."
            )
        if cls.kafka_values(cls.spark, cls.topic):
            raise RuntimeError("The test topic must be empty.")

        # Merchants export, also used for the Silver enrichment.
        export_dir = Path(f"/tmp/sahlpay-backend-{cls.run_id}")
        export_dir.mkdir(exist_ok=True)
        cls.export_path = export_dir / "merchants.json"
        cls.export_path.write_text(
            json.dumps(call("GET", "/merchants/export"), indent=2)
        )
        cls.merchants = load_merchants(
            cls.spark, f"file://{cls.export_path}"
        ).cache()

        cls.expected = cls.run_scenario()

    @classmethod
    def run_scenario(cls):
        """Create and move transactions; return the expected events."""

        expected = []
        for index, (tx_type, payee, statuses) in enumerate(SCENARIO):
            tx = call("POST", "/transactions", {
                "type": tx_type,
                "payer_wallet": f"W-{30000 + index}",
                "payee_id": payee,
                "device_id": f"D-{30000 + index}",
                "city": "Rabat" if tx_type == "P2P" else "Casablanca",
                "channel": "APP",
                "amount_mad": 100 + index + 0.25,
            })
            expected.append((tx["tx_id"], "INITIATED", tx_type))
            for status in statuses:
                call("POST", f"/transactions/{tx['tx_id']}/status",
                     {"status": status})
                expected.append((tx["tx_id"], status, tx_type))
        print(f"API: {len(SCENARIO)} transactions, {len(expected)} events",
              flush=True)
        return expected

    @staticmethod
    def kafka_values(spark, topic):
        return (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .select("key", "value")
            .collect()
        )

    def stream(self):
        return parse_transactions(read_kafka_stream(
            self.spark, topic=self.topic, starting_offsets="earliest"
        ))

    # Numbered: the replay of test 3 adds an event to the topic.

    # --- ST-32-03 --------------------------------------------------------

    def test_1_spark_reads_exactly_the_api_events(self):
        name = f"backend_events_{self.run_id}"
        query = (
            self.stream().writeStream
            .format("memory").queryName(name)
            .trigger(availableNow=True)
            .start()
        )
        self.assertTrue(query.awaitTermination(180), "Query timed out.")
        self.assertIsNone(query.exception())
        for p in query.recentProgress:
            print(f"  micro-batch {p['batchId']}: {p['numInputRows']} rows",
                  flush=True)

        rows = self.spark.table(name).collect()
        self.spark.table(name).select(
            "tx_id", "type", "status", "amount_mad", "event_time"
        ).orderBy("event_time", "tx_id").show(20, truncate=False)

        self.assertEqual(
            Counter((r.tx_id, r.status, r.type) for r in rows),
            Counter(self.expected),
        )
        for row in rows:
            self.assertNotIn(None, row.asDict().values(), row)

    def test_2_merchants_export_is_read_by_load_merchants(self):
        self.assertEqual(self.merchants.count(), 300)
        nulls = sum(
            self.merchants.filter(self.merchants[c].isNull()).count()
            for c in self.merchants.columns
        )
        self.assertEqual(nulls, 0)

    # --- ST-32-04 --------------------------------------------------------

    def run_silver_wave(self):
        query = start_silver_sink(
            to_silver(self.stream(), self.merchants),
            destination_path=self.root + "silver/",
            checkpoint_path=self.root + "checkpoint/",
            available_now=True,
        )
        self.assertTrue(query.awaitTermination(180), "Query timed out.")
        self.assertIsNone(query.exception())

    def silver_rows(self):
        return (
            self.spark.read.schema(SILVER_CLEAN_SCHEMA)
            .parquet(self.root + "silver/")
            .select(*SILVER_CLEAN_SCHEMA.fieldNames())
            .collect()
        )

    def test_3_silver_contains_enriched_events_without_replay_duplicate(self):
        self.run_silver_wave()
        rows = self.silver_rows()
        print(f"Silver after wave 1: {len(rows)} rows", flush=True)

        self.assertEqual(
            Counter((r.tx_id, r.status, r.type) for r in rows),
            Counter(self.expected),
        )
        for row in rows:
            if row.type == "P2M":
                self.assertIsNotNone(row.merchant_name, row)
                self.assertIsNotNone(row.merchant_category, row)
            else:
                self.assertIsNone(row.merchant_name, row)

        # Replay: publish again the first event already in the topic.
        key, value = self.kafka_values(self.spark, self.topic)[0]
        (
            self.spark.createDataFrame([(key, value)], "key binary, value binary")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", self.topic)
            .save()
        )
        self.assertEqual(
            len(self.kafka_values(self.spark, self.topic)),
            len(self.expected) + 1,
        )

        self.run_silver_wave()
        rows = self.silver_rows()
        print(f"Silver after replay: {len(rows)} rows", flush=True)
        keys = Counter((r.tx_id, r.status) for r in rows)
        self.assertEqual(len(rows), len(self.expected))
        self.assertEqual(max(keys.values()), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
