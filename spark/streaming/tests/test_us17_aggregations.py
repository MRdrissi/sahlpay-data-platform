"""Tests for US-17 aggregations by city and status.

Run in local[2], without Kafka: the streaming test reads the
shared US-09 fixtures with the file source.
"""

import os
import shutil
import tempfile
import unittest

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, LongType

from dataframe_loader import TRANSACTION_SCHEMA, load_transactions
from us17_aggregations import aggregate_by_city_status


BATCH_DIR = os.environ.get(
    "SAHLPAY_BATCH_DIR", "/home/spark/spark/batch"
)
FIXTURE = os.path.join(
    BATCH_DIR, "tests", "fixtures", "dataframes", "transactions.jsonl"
)

# (city, status) -> (event_count, total_mad, average_mad)
EXPECTED = {
    ("Rabat", "COMPLETED"): (5, Decimal("2250.00"), Decimal("450.00")),
    ("Rabat", "REJECTED"): (1, Decimal("49.99"), Decimal("49.99")),
    ("Casablanca", "COMPLETED"): (2, Decimal("2050.00"), Decimal("1025.00")),
    ("Casablanca", "INITIATED"): (1, Decimal("80.00"), Decimal("80.00")),
    ("Fes", "COMPLETED"): (1, Decimal("1999.99"), Decimal("1999.99")),
    ("Fes", "AUTHORIZED"): (1, Decimal("300.00"), Decimal("300.00")),
    ("Fes", "REVERSED"): (1, Decimal("70.00"), Decimal("70.00")),
}


def as_dict(rows):
    return {
        (row["city"], row["status"]): (
            row["event_count"],
            row["total_mad"],
            row["average_mad"],
        )
        for row in rows
    }


class TestUS17Aggregations(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US17-Aggregations-Tests")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.transactions = load_transactions(cls.spark, FIXTURE)

    def test_static_results(self):
        result = aggregate_by_city_status(self.transactions)

        self.assertEqual(as_dict(result.collect()), EXPECTED)

    def test_all_events_counted(self):
        result = aggregate_by_city_status(self.transactions)
        total = sum(row["event_count"] for row in result.collect())

        # The duplicated (tx_id, status) event is kept.
        self.assertEqual(total, 12)

    def test_output_schema(self):
        result = aggregate_by_city_status(self.transactions)
        types = {f.name: f.dataType for f in result.schema.fields}

        self.assertEqual(
            list(types),
            ["city", "status", "event_count", "total_mad", "average_mad"],
        )
        self.assertEqual(types["event_count"], LongType())
        self.assertIsInstance(types["total_mad"], DecimalType)
        self.assertEqual(types["average_mad"].scale, 2)

    def test_missing_column_rejected(self):
        with self.assertRaises(ValueError):
            aggregate_by_city_status(self.transactions.drop("status"))

    def test_streaming_matches_static(self):
        source = tempfile.mkdtemp(prefix="us17-source-")
        checkpoint = tempfile.mkdtemp(prefix="us17-checkpoint-")
        self.addCleanup(shutil.rmtree, source, True)
        self.addCleanup(shutil.rmtree, checkpoint, True)
        shutil.copy(FIXTURE, source)

        stream = (
            self.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .json(source)
        )
        aggregated = aggregate_by_city_status(stream)

        self.assertTrue(aggregated.isStreaming)

        query = (
            aggregated.writeStream
            .format("memory")
            .queryName("us17_city_status")
            .outputMode("complete")
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        rows = self.spark.table("us17_city_status").collect()

        self.assertEqual(as_dict(rows), EXPECTED)


if __name__ == "__main__":
    unittest.main(verbosity=2)
