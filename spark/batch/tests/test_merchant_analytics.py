"""Tests for US-10 merchant enrichment and revenue analytics."""

import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_loader import (
    load_transactions,
    load_merchants,
)

from merchant_analytics import (
    enrich_p2m_transactions,
    completed_matched_payments,
    unmatched_payments,
    summarize_revenue_by_category,
    summarize_revenue_by_city,
)


FIXTURES = (
        Path(__file__).resolve().parent
        / "fixtures"
        / "dataframes"
)


class TestMerchantJoins(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US10-Joins")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.transactions = load_transactions(
            cls.spark,
            str(FIXTURES / "transactions.jsonl"),
        )

        cls.merchants = load_merchants(
            cls.spark,
            str(FIXTURES / "merchants.json"),
        )

        cls.enriched = enrich_p2m_transactions(
            cls.transactions,
            cls.merchants,
        ).cache()

        cls.addClassCleanup(cls.enriched.unpersist)

    def test_merchant_reference_uniqueness(self):
        metrics = self.merchants.agg(
            F.count("*").alias("events"),
            F.countDistinct("merchant_id").alias("ids"),
        ).first()

        self.assertEqual(metrics.events, 4)
        self.assertEqual(metrics.events, metrics.ids)

    def test_join_cardinality(self):
        original = (
            self.transactions
            .filter(F.col("type") == "P2M")
            .select("tx_id", "status")
            .collect()
        )

        enriched = (
            self.enriched
            .select("tx_id", "status")
            .collect()
        )

        self.assertEqual(len(enriched), 11)
        self.assertCountEqual(original, enriched)

    def test_merchant_enrichment(self):
        event = (
            self.enriched
            .filter(F.col("payee_id") == "M-001")
            .first()
        )

        self.assertEqual(event.merchant_id, "M-001")
        self.assertEqual(event.merchant_name, "Merchant 001")
        self.assertEqual(event.merchant_city, "Rabat")
        self.assertEqual(event.merchant_category, "epicerie")

        self.assertEqual(len(self.enriched.columns), 16)

    def test_unmatched_payment(self):
        rows = unmatched_payments(
            self.enriched
        ).collect()

        self.assertEqual(len(rows), 1)

        event = rows[0]

        self.assertEqual(event.payee_id, "M-999")
        self.assertEqual(event.amount_mad, Decimal("2000.01"))
        self.assertIsNone(event.merchant_id)
        self.assertIsNone(event.merchant_category)

    def test_completed_matched_payments(self):
        payments = completed_matched_payments(
            self.enriched
        )

        metrics = payments.agg(
            F.count("*").alias("events"),
            F.sum("amount_mad").alias("total_mad"),
        ).first()

        self.assertEqual(metrics.events, 6)
        self.assertEqual(
            metrics.total_mad,
            Decimal("4199.98"),
        )

    def test_revenue_by_category(self):
        actual = {
            row.merchant_category: (
                row.event_count,
                row.total_mad,
            )
            for row in summarize_revenue_by_category(
                self.enriched
            ).collect()
        }

        self.assertEqual(
            actual,
            {
                "epicerie": (4, Decimal("2149.98")),
                "carburant": (2, Decimal("2050.00")),
            },
        )

    def test_revenue_by_city(self):
        actual = {
            row.merchant_city: (
                row.event_count,
                row.total_mad,
            )
            for row in summarize_revenue_by_city(
                self.enriched
            ).collect()
        }

        self.assertEqual(
            actual,
            {
                "Rabat": (3, Decimal("149.99")),
                "Casablanca": (2, Decimal("2050.00")),
                "Fes": (1, Decimal("1999.99")),
            },
        )

    def test_merchant_city_not_transaction_city(self):
        transactions = self.transactions.withColumn(
            "city",
            F.lit("Tanger"),
        )

        enriched = enrich_p2m_transactions(
            transactions,
            self.merchants,
        )

        cities = {
            row.merchant_city
            for row in summarize_revenue_by_city(
                enriched
            ).collect()
        }

        self.assertEqual(
            cities,
            {"Rabat", "Casablanca", "Fes"},
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
