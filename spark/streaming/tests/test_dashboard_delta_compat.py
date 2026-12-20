"""ST-33-01: Gold test tables written by Spark (Delta 3.3.2) for the
dashboard compatibility test (deltalake / delta-rs).

Writes the three Gold tables with the US-20 schemas under
    s3a://lake/tests/dashboard/<run id>/gold/<table>/
and keeps them: services/dashboard/tests/test_spark_compat.py then reads
them from the host with deltalake. Run id from SAHLPAY_DASHBOARD_RUN_ID.
"""

import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession

from spark.streaming.us20_kpi_contract import (
    KPI_CITY_SLIDING_SCHEMA,
    KPI_CITY_TUMBLING_SCHEMA,
    WALLET_SESSION_SCHEMA,
)


RUN_ID = os.environ.get("SAHLPAY_DASHBOARD_RUN_ID", "manual")
ROOT = f"s3a://lake/tests/dashboard/{RUN_ID}/gold/"


def utc(hour, minute):
    return datetime(2026, 12, 19, hour, minute, tzinfo=timezone.utc)


METRICS = (3, Decimal("450.00"), Decimal("150.00"), 2, 1, Decimal("33.33"))

CITY_ROWS = [
    (utc(10, 0), utc(10, 10), "Rabat", *METRICS),
    (utc(10, 0), utc(10, 10), "Fes", 1, Decimal("80.50"), Decimal("80.50"), 1, 0, Decimal("0.00")),
    (utc(10, 10), utc(10, 20), "Rabat", *METRICS),
]
SESSION_ROWS = [
    (utc(10, 1), utc(10, 9), "W-10001", 180, *METRICS),
]

TABLES = {
    "kpi_city_10min": (KPI_CITY_TUMBLING_SCHEMA, CITY_ROWS),
    "kpi_city_sliding": (KPI_CITY_SLIDING_SCHEMA, CITY_ROWS),
    "wallet_sessions": (WALLET_SESSION_SCHEMA, SESSION_ROWS),
}


class TestDashboardDeltaCompat(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Dashboard-DeltaCompat")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_write_gold_tables_for_the_dashboard(self):
        for name, (schema, rows) in TABLES.items():
            path = ROOT + name + "/"
            (
                self.spark.createDataFrame(rows, schema)
                .write.format("delta").mode("overwrite").save(path)
            )
            back = self.spark.read.format("delta").load(path)
            self.assertEqual(back.count(), len(rows))
            self.assertEqual(back.schema.names, schema.names)
            print(f"{name}: {len(rows)} rows -> {path}")
        print(f"Dashboard compatibility root: s3://lake/tests/dashboard/{RUN_ID}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
