"""Validate the shared deterministic DataFrame fixtures."""

import unittest

from collections import Counter
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from dataframe_loader import (
    TRANSACTION_SCHEMA,
    MERCHANT_SCHEMA,
    TIMEZONE,
    load_transactions,
    load_merchants,
)


FIXTURES = Path(__file__).resolve().parent / "fixtures" / "dataframes"


class TestDataFrameFixtures(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-DataFrame-Fixtures")
            .config("spark.sql.session.timeZone", TIMEZONE)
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

        cls.invalid_transactions = load_transactions(
            cls.spark,
            str(FIXTURES / "invalid_transactions.jsonl"),
        )

        cls.events = cls.transactions.collect()
        cls.references = cls.merchants.collect()
        cls.invalid_events = cls.invalid_transactions.collect()

    def test_schemas_and_counts(self):
        self.assertEqual(
            self.transactions.schema, TRANSACTION_SCHEMA
        )
        self.assertEqual(
            self.merchants.schema, MERCHANT_SCHEMA
        )

        self.assertEqual(len(self.events), 12)
        self.assertEqual(len(self.references), 4)
        self.assertEqual(len(self.invalid_events), 3)

        for row in self.events + self.references:
            self.assertTrue(all(value is not None for value in row))

    def test_transaction_types_and_statuses(self):
        self.assertEqual(
            Counter(row.type for row in self.events),
            {"P2M": 11, "P2P": 1},
        )

        self.assertEqual(
            Counter(row.status for row in self.events),
            {
                "COMPLETED": 8,
                "REJECTED": 1,
                "AUTHORIZED": 1,
                "INITIATED": 1,
                "REVERSED": 1,
            },
        )

    def test_duplicates_and_distinct_statuses(self):
        ids = {row.tx_id for row in self.events}

        pairs = Counter(
            (row.tx_id, row.status) for row in self.events
        )

        self.assertEqual(len(ids), 10)
        self.assertEqual(len(pairs), 11)

        self.assertEqual(
            pairs[("TX-0000000001", "COMPLETED")], 2
        )
        self.assertEqual(
            pairs[("TX-0000000001", "REJECTED")], 1
        )

    def test_amount_boundaries(self):
        amounts = {row.amount_mad for row in self.events}

        boundaries = {
            Decimal("49.99"),
            Decimal("50.00"),
            Decimal("50.01"),
            Decimal("1999.99"),
            Decimal("2000.00"),
            Decimal("2000.01"),
        }

        self.assertTrue(boundaries.issubset(amounts))

    def test_merchant_references(self):
        merchant_ids = {
            row.merchant_id for row in self.references
        }

        payee_ids = {
            row.payee_id
            for row in self.events
            if row.type == "P2M"
        }

        self.assertEqual(len(merchant_ids), 4)
        self.assertEqual(payee_ids - merchant_ids, {"M-999"})
        self.assertEqual(merchant_ids - payee_ids, {"M-004"})

    def test_expected_completed_totals(self):
        totals = Counter()
        counts = Counter()

        for row in self.events:
            if row.status == "COMPLETED":
                totals[row.city] += row.amount_mad
                counts[row.city] += 1

        self.assertEqual(
            dict(totals),
            {
                "Rabat": Decimal("2250.00"),
                "Casablanca": Decimal("2050.00"),
                "Fes": Decimal("1999.99"),
            },
        )

        self.assertEqual(
            dict(counts),
            {"Rabat": 5, "Casablanca": 2, "Fes": 1},
        )

    def test_invalid_transactions(self):
        events = {
            row.tx_id: row for row in self.invalid_events
        }

        self.assertIsNone(
            events["TX-0000000011"].amount_mad
        )

        self.assertEqual(
            events["TX-0000000012"].amount_mad,
            Decimal("0.00"),
        )

        self.assertEqual(
            events["TX-0000000013"].status,
            "UNKNOWN",
        )

    def test_timestamp_and_decimal(self):
        self.assertEqual(
            self.spark.conf.get("spark.sql.session.timeZone"),
            "UTC",
        )

        event = (
            self.transactions
            .filter("tx_id = 'TX-0000000001' AND status = 'COMPLETED'")
            .selectExpr(
                "amount_mad",
                "date_format(event_time, 'yyyy-MM-dd HH:mm:ss') AS event_time_utc",
            )
            .first()
        )

        self.assertEqual(
            event.amount_mad,
            Decimal("49.99"),
        )

        self.assertEqual(
            event.event_time_utc,
            "2026-11-07 08:00:01",
        )

    def test_merchant_values(self):
        merchant = next(
            row for row in self.references
            if row.merchant_id == "M-001"
        )

        self.assertEqual(merchant.name, "Merchant 001")
        self.assertEqual(merchant.city, "Rabat")
        self.assertEqual(merchant.category, "epicerie")

        self.assertAlmostEqual(merchant.latitude, 34.02090)
        self.assertAlmostEqual(merchant.longitude, -6.84160)


if __name__ == "__main__":
    unittest.main(verbosity=2)