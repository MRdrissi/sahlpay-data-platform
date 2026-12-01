"""Unit and reference-data tests for ST-12-01."""

import os
import unittest

from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    load_transactions,
)

from spark.batch.us12_cleaning import (
    REQUIRED_STRING_FIELDS,
    filter_required_fields,
    filter_business_values,
    deduplicate_transactions,
    clean_transactions,
)


class TestUS12Cleaning(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US12-Cleaning")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    @staticmethod
    def make_transaction(**overrides):
        """Create a valid reference transaction."""

        transaction = {
            "tx_id": "TX-001",
            "type": "P2M",
            "payer_wallet": "W-001",
            "payee_id": "M-001",
            "device_id": "D-001",
            "city": "Rabat",
            "channel": "APP",
            "status": "COMPLETED",
            "amount_mad": Decimal("250.00"),
            "event_time": datetime(
                2026, 11, 7, 8, 0, 0,
                tzinfo=timezone.utc,
            ),
        }

        transaction.update(overrides)

        return transaction

    def make_dataframe(self, rows):
        return self.spark.createDataFrame(
            rows,
            schema=TRANSACTION_SCHEMA,
        )

    def test_required_fields(self):
        rows = [
            self.make_transaction(tx_id="TX-VALID"),
        ]

        # Reject null, empty and whitespace-only strings.
        for field in REQUIRED_STRING_FIELDS:
            for value in (None, "", " \t "):
                rows.append(
                    self.make_transaction(**{field: value})
                )

        # Reject missing amount and timestamp.
        rows.extend([
            self.make_transaction(amount_mad=None),
            self.make_transaction(event_time=None),
        ])

        result = filter_required_fields(
            self.make_dataframe(rows)
        ).collect()

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].tx_id, "TX-VALID")

    def test_business_values(self):
        rows = [
            # Valid transactions.
            self.make_transaction(tx_id="TX-VALID-P2M"),
            self.make_transaction(
                tx_id="TX-VALID-P2P",
                type="P2P",
                payee_id="W-002",
            ),

            # Invalid transaction type.
            self.make_transaction(type="UNKNOWN"),

            # Invalid status, channel and city.
            self.make_transaction(status="UNKNOWN"),
            self.make_transaction(channel="UNKNOWN"),
            self.make_transaction(city="UNKNOWN"),

            # Invalid amounts.
            self.make_transaction(
                amount_mad=Decimal("0.00")
            ),
            self.make_transaction(
                amount_mad=Decimal("-100.00")
            ),

            # Inconsistent transaction beneficiaries.
            self.make_transaction(
                type="P2M",
                payee_id="W-002",
            ),
            self.make_transaction(
                type="P2P",
                payee_id="M-002",
            ),
        ]

        result = filter_business_values(
            self.make_dataframe(rows)
        ).collect()

        self.assertEqual(len(result), 2)

        self.assertEqual(
            {row.tx_id for row in result},
            {"TX-VALID-P2M", "TX-VALID-P2P"},
        )

    def test_preserve_different_statuses(self):
        statuses = (
            "INITIATED",
            "AUTHORIZED",
            "COMPLETED",
            "REJECTED",
            "REVERSED",
        )

        rows = [
            self.make_transaction(status=status)
            for status in statuses
        ]

        # Add one intentional duplicate.
        rows.append(
            self.make_transaction(status="COMPLETED")
        )

        cleaned, metrics = clean_transactions(
            self.make_dataframe(rows)
        )

        result = cleaned.collect()

        self.assertEqual(len(result), 5)

        self.assertEqual(
            {row.status for row in result},
            set(statuses),
        )

        self.assertEqual(metrics["duplicates_removed"], 1)

    def test_deterministic_deduplication(self):
        original = self.make_transaction()

        newer = self.make_transaction(
            amount_mad=Decimal("300.00"),
            event_time=(
                    original["event_time"]
                    + timedelta(minutes=1)
            ),
        )

        same_timestamp = dict(newer)
        same_timestamp["amount_mad"] = Decimal("200.00")

        rows = [
            original,
            newer,
            same_timestamp,
        ]

        first = deduplicate_transactions(
            self.make_dataframe(rows).repartition(2)
        ).collect()

        second = deduplicate_transactions(
            self.make_dataframe(
                list(reversed(rows))
            ).repartition(3)
        ).collect()

        self.assertEqual(len(first), 1)
        self.assertEqual(first, second)

        # Latest timestamp wins.
        # Equal timestamps are resolved using
        # the deterministic ordering of other fields.
        self.assertEqual(
            first[0].amount_mad,
            Decimal("200.00"),
        )

    def test_cleaning_metrics(self):
        valid = self.make_transaction()

        rows = [
            valid,
            dict(valid),

            self.make_transaction(
                tx_id="TX-002",
                status="REJECTED",
            ),

            self.make_transaction(
                tx_id="TX-003",
                city=None,
                amount_mad=Decimal("-10.00"),
            ),

            self.make_transaction(
                tx_id="TX-004",
                amount_mad=Decimal("-100.00"),
            ),
        ]

        cleaned, metrics = clean_transactions(
            self.make_dataframe(rows)
        )

        expected = {
            "input_rows": 5,
            "missing_required_rows": 1,
            "invalid_business_rows": 1,
            "duplicates_removed": 1,
            "output_rows": 2,
            "total_removed": 3,
        }

        self.assertEqual(metrics, expected)

        self.assertEqual(
            cleaned.schema,
            TRANSACTION_SCHEMA,
        )

        self.assertEqual(
            metrics["input_rows"],
            metrics["output_rows"]
            + metrics["missing_required_rows"]
            + metrics["invalid_business_rows"]
            + metrics["duplicates_removed"],
            )

    def test_empty_dataframe(self):
        cleaned, metrics = clean_transactions(
            self.make_dataframe([])
        )

        self.assertEqual(cleaned.count(), 0)
        self.assertTrue(
            all(value == 0 for value in metrics.values())
        )

    def test_bronze_reference(self):
        path = os.environ.get(
            "SAHLPAY_BRONZE_PATH",
            "data/transactions_history.jsonl",
        )

        bronze = load_transactions(
            self.spark,
            path,
        ).cache()

        self.addCleanup(bronze.unpersist)

        cleaned, metrics = clean_transactions(bronze)

        cleaned = cleaned.cache()
        self.addCleanup(cleaned.unpersist)

        expected = {
            "input_rows": 50000,
            "missing_required_rows": 0,
            "invalid_business_rows": 0,
            "duplicates_removed": 1000,
            "output_rows": 49000,
            "total_removed": 1000,
        }

        print("\n===== US-12 CLEANING METRICS =====")

        for name, value in metrics.items():
            print(f"{name}: {value}")

        self.assertEqual(metrics, expected)

        duplicate_pairs = (
            cleaned
            .groupBy("tx_id", "status")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        self.assertEqual(duplicate_pairs, 0)

        self.assertEqual(
            cleaned.schema,
            TRANSACTION_SCHEMA,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
