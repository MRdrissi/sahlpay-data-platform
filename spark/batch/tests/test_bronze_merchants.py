"""Integration tests for loading the Bronze merchant reference."""

import os
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_loader import (
    MERCHANTS_PATH,
    MERCHANT_SCHEMA,
    load_merchants,
)


class TestBronzeMerchants(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Bronze-Merchants")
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

        cls.merchants = load_merchants(cls.spark).cache()
        cls.addClassCleanup(cls.merchants.unpersist)

    def test_schema(self):
        self.assertEqual(
            self.merchants.schema,
            MERCHANT_SCHEMA,
        )

    def test_merchant_counts_and_uniqueness(self):
        metrics = self.merchants.agg(
            F.count("*").alias("merchants"),
            F.countDistinct("merchant_id").alias("unique_ids"),
            F.countDistinct("city").alias("cities"),
            F.countDistinct("category").alias("categories"),
        ).first()

        print(f"\nSource: {MERCHANTS_PATH}")
        print(f"Master: {self.spark.sparkContext.master}")
        print(f"Merchants: {metrics.merchants}")
        print(f"Unique merchant IDs: {metrics.unique_ids}")
        print(f"Cities: {metrics.cities}")
        print(f"Categories: {metrics.categories}")

        self.assertEqual(metrics.merchants, 300)
        self.assertEqual(metrics.unique_ids, 300)
        self.assertEqual(metrics.cities, 10)
        self.assertEqual(metrics.categories, 6)

    def test_no_unexpected_null_values(self):
        counts = self.merchants.agg(
            *[
                F.count(F.col(column)).alias(column)
                for column in self.merchants.columns
            ]
        ).first()

        for column in self.merchants.columns:
            with self.subTest(column=column):
                self.assertEqual(counts[column], 300)

    def test_geographic_coordinates(self):
        invalid = self.merchants.filter(
            F.col("latitude").isNull()
            | F.col("longitude").isNull()
            | F.isnan("latitude")
            | F.isnan("longitude")
            | (~F.col("latitude").between(-90, 90))
            | (~F.col("longitude").between(-180, 180))
        ).count()

        self.assertEqual(invalid, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)