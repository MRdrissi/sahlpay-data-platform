"""ST-31-03: load_merchants reads the backend merchants.json export.

The export is uploaded first by the backend command
`python -m app.merchants_cli export --destination s3://lake/...`;
its s3a:// path is given by SAHLPAY_MERCHANTS_EXPORT_PATH.
"""

import os
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import MERCHANT_SCHEMA, load_merchants


EXPECTED_MERCHANTS = 300


@unittest.skipUnless(
    os.environ.get("SAHLPAY_MERCHANTS_EXPORT_PATH"),
    "Set SAHLPAY_MERCHANTS_EXPORT_PATH to the uploaded export (s3a://...).",
)
class TestMerchantsExport(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.path = os.environ["SAHLPAY_MERCHANTS_EXPORT_PATH"]
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Merchants-Export-Tests")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
            .config(
                "spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"]
            )
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        # FAILFAST: a malformed export fails here.
        cls.merchants = load_merchants(cls.spark, cls.path).cache()
        print(f"\nExport: {cls.path}", flush=True)

    def test_schema(self):
        self.assertEqual(self.merchants.schema, MERCHANT_SCHEMA)

    def test_count_and_unique_ids(self):
        self.assertEqual(self.merchants.count(), EXPECTED_MERCHANTS)
        self.assertEqual(
            self.merchants.select("merchant_id").distinct().count(),
            EXPECTED_MERCHANTS,
        )

    def test_no_null(self):
        nulls = self.merchants.select([
            F.sum(F.col(c).isNull().cast("int")).alias(c)
            for c in self.merchants.columns
        ]).first().asDict()
        print(f"Nulls per column: {nulls}", flush=True)
        self.assertEqual(set(nulls.values()), {0})


if __name__ == "__main__":
    unittest.main(verbosity=2)
