"""Tests for US-10 DataFrame business analytics."""

import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from dataframe_loader import load_transactions

from dataframe_analytics import (
    filter_transactions,
    summarize_by_city,
    top_five_merchants,
)


FIXTURES = Path(__file__).resolve().parent / "fixtures"


class TestDataFrameAnalytics(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US10-DataFrames")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.transactions = load_transactions(
            cls.spark,
            str(FIXTURES / "dataframes" / "transactions.jsonl"),
        )

        cls.reference = load_transactions(
            cls.spark,
            str(FIXTURES / "us07_reference.jsonl"),
        )

    def test_no_filter_preserves_events(self):
        selected = filter_transactions(self.transactions)

        self.assertEqual(selected.count(), 12)

    def test_individual_filters(self):
        cases = [
            ({"transaction_type": "P2P"}, 1),
            ({"status": "COMPLETED"}, 8),
            ({"city": "rAbAt"}, 6),
        ]

        for criteria, expected in cases:
            with self.subTest(criteria=criteria):
                selected = filter_transactions(
                    self.transactions,
                    **criteria,
                )

                self.assertEqual(selected.count(), expected)

    def test_combined_filters(self):
        selected = filter_transactions(
            self.transactions,
            transaction_type="P2M",
            status="COMPLETED",
            city="rabat",
        )

        self.assertEqual(selected.count(), 4)

    def test_completed_city_aggregations(self):
        selected = filter_transactions(
            self.transactions,
            status="COMPLETED",
        )

        actual = {
            row.city: (
                row.event_count,
                row.total_mad,
                row.average_mad,
            )
            for row in summarize_by_city(selected).collect()
        }

        self.assertEqual(
            actual,
            {
                "Rabat": (
                    5,
                    Decimal("2250.00"),
                    Decimal("450.00"),
                ),
                "Casablanca": (
                    2,
                    Decimal("2050.00"),
                    Decimal("1025.00"),
                ),
                "Fes": (
                    1,
                    Decimal("1999.99"),
                    Decimal("1999.99"),
                ),
            },
        )

    def test_city_aggregations_rdd_reference(self):
        actual = {
            row.city: (
                row.event_count,
                row.total_mad,
                row.average_mad,
            )
            for row in summarize_by_city(self.reference).collect()
        }

        self.assertEqual(
            actual,
            {
                "Rabat": (
                    6,
                    Decimal("540.21"),
                    Decimal("90.04"),
                ),
                "Casablanca": (
                    2,
                    Decimal("120.01"),
                    Decimal("60.01"),
                ),
                "Fes": (
                    3,
                    Decimal("280.00"),
                    Decimal("93.33"),
                ),
            },
        )

    def test_top_merchants_shared_fixture(self):
        actual = [
            (row.payee_id, row.total_mad)
            for row in top_five_merchants(
                self.transactions
            ).collect()
        ]

        self.assertEqual(
            actual,
            [
                ("M-002", Decimal("2050.00")),
                ("M-999", Decimal("2000.01")),
                ("M-003", Decimal("1999.99")),
                ("M-001", Decimal("149.99")),
            ],
        )

    def test_top_five_rdd_reference(self):
        actual = [
            (row.payee_id, row.total_mad)
            for row in top_five_merchants(
                self.reference
            ).collect()
        ]

        self.assertEqual(
            actual,
            [
                ("M-001", Decimal("80.21")),
                ("M-002", Decimal("70.00")),
                ("M-003", Decimal("60.00")),
                ("M-004", Decimal("50.01")),
                ("M-005", Decimal("40.00")),
            ],
        )

    def test_filtered_rdd_reference(self):
        selected = filter_transactions(
            self.reference,
            transaction_type="P2M",
            status="COMPLETED",
            city="Rabat",
        )

        row = summarize_by_city(selected).first()

        self.assertEqual(row.event_count, 4)
        self.assertEqual(row.total_mad, Decimal("140.21"))
        self.assertEqual(row.average_mad, Decimal("35.05"))

        merchants = [
            (row.payee_id, row.total_mad)
            for row in top_five_merchants(selected).collect()
        ]

        self.assertEqual(
            merchants,
            [
                ("M-001", Decimal("80.21")),
                ("M-003", Decimal("60.00")),
            ],
        )

    def test_empty_selection(self):
        selected = filter_transactions(
            self.transactions,
            city="Oujda",
        )

        self.assertEqual(
            summarize_by_city(selected).count(), 0
        )

        self.assertEqual(
            top_five_merchants(selected).count(), 0
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
