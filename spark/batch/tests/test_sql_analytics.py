"""Tests for US-10 Spark SQL business analytics."""

import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from dataframe_loader import load_transactions

import dataframe_analytics as df_api
import sql_analytics as sql_api


FIXTURES = Path(__file__).resolve().parent / "fixtures"

REFERENCE_VIEW = "sahlpay_reference"
SELECTED_VIEW = "sahlpay_selected"


class TestSQLAnalytics(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US10-SQL")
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

        sql_api.register_transactions_view(
            cls.transactions,
        )

        sql_api.register_transactions_view(
            cls.reference,
            REFERENCE_VIEW,
        )

    def assert_same_rows(self, actual, expected):
        self.assertEqual(actual.columns, expected.columns)

        self.assertCountEqual(
            actual.collect(),
            expected.collect(),
        )

    def test_no_filter_preserves_events(self):
        actual = sql_api.filter_transactions(self.spark)

        self.assertEqual(actual.count(), 12)
        self.assert_same_rows(actual, self.transactions)

    def test_individual_filters(self):
        cases = [
            ({"transaction_type": "P2P"}, 1),
            ({"status": "COMPLETED"}, 8),
            ({"city": "rAbAt"}, 6),
        ]

        for criteria, count in cases:
            with self.subTest(criteria=criteria):
                actual = sql_api.filter_transactions(
                    self.spark,
                    **criteria,
                )

                expected = df_api.filter_transactions(
                    self.transactions,
                    **criteria,
                )

                self.assertEqual(actual.count(), count)
                self.assert_same_rows(actual, expected)

    def test_combined_filters(self):
        criteria = {
            "transaction_type": "P2M",
            "status": "COMPLETED",
            "city": "rabat",
        }

        actual = sql_api.filter_transactions(
            self.spark,
            **criteria,
        )

        expected = df_api.filter_transactions(
            self.transactions,
            **criteria,
        )

        self.assertEqual(actual.count(), 4)
        self.assert_same_rows(actual, expected)

    def test_completed_city_aggregations(self):
        selected = sql_api.filter_transactions(
            self.spark,
            status="COMPLETED",
        )

        sql_api.register_transactions_view(
            selected,
            SELECTED_VIEW,
        )

        actual = sql_api.summarize_by_city(
            self.spark,
            SELECTED_VIEW,
        )

        expected = df_api.summarize_by_city(
            df_api.filter_transactions(
                self.transactions,
                status="COMPLETED",
            )
        )

        self.assert_same_rows(actual, expected)

        results = {
            row.city: (
                row.event_count,
                row.total_mad,
                row.average_mad,
            )
            for row in actual.collect()
        }

        self.assertEqual(
            results,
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
        actual = sql_api.summarize_by_city(
            self.spark,
            REFERENCE_VIEW,
        )

        expected = df_api.summarize_by_city(
            self.reference,
        )

        self.assert_same_rows(actual, expected)

    def test_top_merchants_shared_fixture(self):
        actual = sql_api.top_five_merchants(
            self.spark,
        )

        expected = df_api.top_five_merchants(
            self.transactions,
        )

        self.assertEqual(
            actual.collect(),
            expected.collect(),
        )

    def test_top_five_rdd_reference(self):
        actual = sql_api.top_five_merchants(
            self.spark,
            REFERENCE_VIEW,
        )

        expected = df_api.top_five_merchants(
            self.reference,
        )

        self.assertEqual(
            actual.collect(),
            expected.collect(),
        )

        self.assertEqual(
            [
                (row.payee_id, row.total_mad)
                for row in actual.collect()
            ],
            [
                ("M-001", Decimal("80.21")),
                ("M-002", Decimal("70.00")),
                ("M-003", Decimal("60.00")),
                ("M-004", Decimal("50.01")),
                ("M-005", Decimal("40.00")),
            ],
        )

    def test_filtered_rdd_reference(self):
        criteria = {
            "transaction_type": "P2M",
            "status": "COMPLETED",
            "city": "Rabat",
        }

        selected = sql_api.filter_transactions(
            self.spark,
            view_name=REFERENCE_VIEW,
            **criteria,
        )

        sql_api.register_transactions_view(
            selected,
            SELECTED_VIEW,
        )

        actual = sql_api.summarize_by_city(
            self.spark,
            SELECTED_VIEW,
        )

        expected_selected = df_api.filter_transactions(
            self.reference,
            **criteria,
        )

        expected = df_api.summarize_by_city(
            expected_selected,
        )

        self.assert_same_rows(actual, expected)

        self.assertEqual(
            sql_api.top_five_merchants(
                self.spark,
                SELECTED_VIEW,
            ).collect(),
            df_api.top_five_merchants(
                expected_selected,
            ).collect(),
        )

    def test_empty_selection(self):
        selected = sql_api.filter_transactions(
            self.spark,
            city="Oujda",
        )

        sql_api.register_transactions_view(
            selected,
            SELECTED_VIEW,
        )

        self.assertEqual(
            sql_api.summarize_by_city(
                self.spark,
                SELECTED_VIEW,
            ).count(),
            0,
        )

        self.assertEqual(
            sql_api.top_five_merchants(
                self.spark,
                SELECTED_VIEW,
            ).count(),
            0,
        )

    def test_parameter_with_special_characters(self):
        actual = sql_api.filter_transactions(
            self.spark,
            city="Rabat'",
        )

        self.assertEqual(actual.count(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
