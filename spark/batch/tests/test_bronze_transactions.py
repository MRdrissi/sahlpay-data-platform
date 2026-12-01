"""Integration tests for loading the Bronze transaction history."""

import os
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_loader import (
    BRONZE_PATH,
    TRANSACTION_SCHEMA,
    load_transactions,
)


class TestBronzeTransactions(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Bronze-Transactions")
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

        cls.transactions = load_transactions(cls.spark).cache()
        cls.addClassCleanup(cls.transactions.unpersist)

    def test_schema(self):
        self.assertEqual(
            self.transactions.schema,
            TRANSACTION_SCHEMA,
        )

    def test_event_counts_and_duplicates(self):
        metrics = self.transactions.agg(
            F.count("*").alias("events"),
            F.countDistinct("tx_id").alias("unique_ids"),
            F.countDistinct("tx_id", "status").alias("unique_pairs"),
        ).first()

        duplicates = metrics.events - metrics.unique_pairs

        print(f"\nSource: {BRONZE_PATH}")
        print(f"Master: {self.spark.sparkContext.master}")
        print(f"Events: {metrics.events}")
        print(f"Unique transaction IDs: {metrics.unique_ids}")
        print(f"Unique transaction/status pairs: {metrics.unique_pairs}")
        print(f"Duplicates: {duplicates}")

        self.assertEqual(metrics.events, 50000)
        self.assertEqual(metrics.unique_ids, 49000)
        self.assertEqual(metrics.unique_pairs, 49000)
        self.assertEqual(duplicates, 1000)

    def test_no_unexpected_null_values(self):
        counts = self.transactions.agg(
            *[
                F.count(F.col(column)).alias(column)
                for column in self.transactions.columns
            ]
        ).first()

        for column in self.transactions.columns:
            with self.subTest(column=column):
                self.assertEqual(counts[column], 50000)


if __name__ == "__main__":
    unittest.main(verbosity=2)