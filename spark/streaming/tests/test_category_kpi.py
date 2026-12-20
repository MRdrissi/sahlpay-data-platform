"""Tests for merchant payment KPIs by city and merchant category."""

import tempfile
import unittest
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession

from spark.streaming.category_kpi import (
    KPI_CITY_CATEGORY_SCHEMA,
    aggregate_city_category,
    aggregate_city_category_sliding,
)
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA


def event(index, minute, city, category, status, amount, kind="P2M"):
    merchant = kind == "P2M"
    return (
        f"TX-{index:010d}", kind, f"W-{index:05d}",
        "M-001" if merchant else "W-99999", "D-001", city, "APP", status,
        Decimal(amount), datetime(2026, 11, 7, 8, minute),
        "Reference merchant" if merchant else None,
        category if merchant else None,
        "standard", date(2026, 11, 7),
    )


EVENTS = [
    event(1, 1, "Rabat", "epicerie", "COMPLETED", "100.00"),
    event(2, 4, "Rabat", "epicerie", "REJECTED", "60.00"),
    event(3, 2, "Rabat", "pharmacie", "COMPLETED", "80.00"),
    event(4, 12, "Rabat", "epicerie", "COMPLETED", "40.00"),
    event(5, 3, "Casablanca", "epicerie", "COMPLETED", "20.00"),
    # P2P transfers have no merchant category: excluded.
    event(6, 5, "Rabat", None, "COMPLETED", "500.00", kind="P2P"),
]


class CityCategoryKpiTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("test-category-kpi")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def rows(self):
        silver = self.spark.createDataFrame(EVENTS, SILVER_CLEAN_SCHEMA)
        result = aggregate_city_category(silver)
        self.assertEqual(result.schema.fieldNames(), KPI_CITY_CATEGORY_SCHEMA.fieldNames())
        return {
            (r.window_start.strftime("%H:%M"), r.city, r.merchant_category):
                (r.event_count, r.total_mad, r.rejected_count, r.rejection_rate)
            for r in result.collect()
        }

    def test_groups_merchant_payments_by_window_city_and_category(self):
        self.assertEqual(self.rows(), {
            ("08:00", "Rabat", "epicerie"): (2, Decimal("160.00"), 1, Decimal("50.00")),
            ("08:00", "Rabat", "pharmacie"): (1, Decimal("80.00"), 0, Decimal("0.00")),
            ("08:10", "Rabat", "epicerie"): (1, Decimal("40.00"), 0, Decimal("0.00")),
            ("08:00", "Casablanca", "epicerie"): (1, Decimal("20.00"), 0, Decimal("0.00")),
        })

    def test_sliding_windows_every_five_minutes(self):
        silver = self.spark.createDataFrame(EVENTS, SILVER_CLEAN_SCHEMA)
        rows = {
            (r.window_start.strftime("%H:%M"), r.city, r.merchant_category): r.event_count
            for r in aggregate_city_category_sliding(silver).collect()
        }
        # 08:01 and 08:04 Rabat epicerie: windows 07:55-08:05 and 08:00-08:10.
        self.assertEqual(rows[("07:55", "Rabat", "epicerie")], 2)
        self.assertEqual(rows[("08:00", "Rabat", "epicerie")], 2)
        # 08:12: windows 08:05-08:15 and 08:10-08:20.
        self.assertEqual(rows[("08:05", "Rabat", "epicerie")], 1)
        self.assertEqual(rows[("08:10", "Rabat", "epicerie")], 1)
        self.assertNotIn(("07:55", "Rabat", None), rows)

    def test_streaming_plan_is_append_compatible(self):
        folder = tempfile.mkdtemp()
        stream = self.spark.readStream.schema(SILVER_CLEAN_SCHEMA).parquet(folder)
        self.assertTrue(aggregate_city_category(stream).isStreaming)


if __name__ == "__main__":
    unittest.main(verbosity=2)
