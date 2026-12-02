"""Integration and reference-data tests for ST-12-02."""

import os
import unittest

from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    load_transactions,
)

from spark.batch.us12_silver import build_silver_dataframe


class TestUS12Silver(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US12-Silver")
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

    def test_silver_schema(self):
        bronze = self.make_dataframe([
            self.make_transaction(),
        ])

        silver, metrics = build_silver_dataframe(bronze)

        self.assertEqual(
            silver.columns,
            TRANSACTION_SCHEMA.fieldNames() + ["amount_band"],
            )

        self.assertEqual(
            silver.schema.fields[:-1],
            TRANSACTION_SCHEMA.fields,
        )

        self.assertEqual(
            silver.schema["amount_band"].dataType,
            StringType(),
        )

        self.assertEqual(metrics["output_rows"], 1)

    def test_cleaning_and_enrichment(self):
        valid_p2m = self.make_transaction(
            amount_mad=Decimal("25.00"),
        )

        rows = [
            valid_p2m,

            # Intentional duplicate.
            dict(valid_p2m),

            # Same transaction, different status.
            self.make_transaction(
                status="INITIATED",
                amount_mad=Decimal("25.00"),
            ),

            # Valid P2P transaction.
            self.make_transaction(
                tx_id="TX-002",
                type="P2P",
                payee_id="W-002",
                amount_mad=Decimal("2500.00"),
            ),

            # Invalid amount.
            self.make_transaction(
                tx_id="TX-003",
                amount_mad=Decimal("-10.00"),
            ),

            # Invalid beneficiary.
            self.make_transaction(
                tx_id="TX-004",
                type="P2P",
                payee_id="M-002",
            ),

            # Missing required field.
            self.make_transaction(
                tx_id="TX-005",
                city=None,
            ),
        ]

        silver, metrics = build_silver_dataframe(
            self.make_dataframe(rows)
        )

        result = silver.collect()

        self.assertEqual(len(result), 3)

        actual = {
            (row.tx_id, row.status, row.type, row.amount_band)
            for row in result
        }

        expected = {
            ("TX-001", "COMPLETED", "P2M", "micro"),
            ("TX-001", "INITIATED", "P2M", "micro"),
            ("TX-002", "COMPLETED", "P2P", "eleve"),
        }

        self.assertEqual(actual, expected)

        self.assertEqual(
            metrics,
            {
                "input_rows": 7,
                "missing_required_rows": 1,
                "invalid_business_rows": 2,
                "duplicates_removed": 1,
                "output_rows": 3,
                "total_removed": 4,
            },
        )

    def test_amount_band_boundaries(self):
        cases = [
            ("0.01", "micro"),
            ("49.99", "micro"),
            ("50.00", "standard"),
            ("250.00", "standard"),
            ("1999.99", "standard"),
            ("2000.00", "standard"),
            ("2000.01", "eleve"),
            ("4999.99", "eleve"),
        ]

        rows = [
            self.make_transaction(
                tx_id=f"TX-{index:03d}",
                amount_mad=Decimal(amount),
            )
            for index, (amount, _) in enumerate(cases)
        ]

        silver, metrics = build_silver_dataframe(
            self.make_dataframe(rows)
        )

        actual = {
            row.amount_mad: row.amount_band
            for row in silver.collect()
        }

        expected = {
            Decimal(amount): band
            for amount, band in cases
        }

        self.assertEqual(actual, expected)
        self.assertEqual(metrics["output_rows"], len(cases))
        self.assertEqual(metrics["total_removed"], 0)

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

        silver, metrics = build_silver_dataframe(bronze)

        silver = silver.cache()
        self.addCleanup(silver.unpersist)

        # Verify cleaning metrics.
        self.assertEqual(
            metrics,
            {
                "input_rows": 50000,
                "missing_required_rows": 0,
                "invalid_business_rows": 0,
                "duplicates_removed": 1000,
                "output_rows": 49000,
                "total_removed": 1000,
            },
        )

        self.assertEqual(silver.count(), 49000)
        self.assertEqual(len(silver.columns), 11)

        # Verify composite key uniqueness.
        duplicate_pairs = (
            silver
            .groupBy("tx_id", "status")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        self.assertEqual(duplicate_pairs, 0)

        # Verify the amount classification independently.
        amount = F.col("amount_mad")
        band = F.col("amount_band")

        valid_classification = (
                ((amount < 50) & (band == "micro"))
                |
                (
                        (amount >= 50)
                        & (amount <= 2000)
                        & (band == "standard")
                )
                |
                ((amount > 2000) & (band == "eleve"))
        )

        invalid_classifications = silver.filter(
            ~F.coalesce(valid_classification, F.lit(False))
        ).count()

        self.assertEqual(invalid_classifications, 0)

        # The reference Bronze dataset contains exact duplicates.
        # Build an independent reference using full-row distinct.
        expected = bronze.distinct().cache()

        self.addCleanup(expected.unpersist)

        self.assertEqual(expected.count(), 49000)

        # Verify preservation of all original columns.
        original_columns = TRANSACTION_SCHEMA.fieldNames()

        silver_original = silver.select(*original_columns)

        self.assertEqual(
            expected.exceptAll(silver_original).count(),
            0,
        )

        self.assertEqual(
            silver_original.exceptAll(expected).count(),
            0,
        )

        # Verify preservation of P2M and P2P transactions.
        expected_types = {
            row["type"]: row["count"]
            for row in expected.groupBy("type").count().collect()
        }

        actual_types = {
            row["type"]: row["count"]
            for row in silver.groupBy("type").count().collect()
        }

        self.assertEqual(
            set(actual_types),
            {"P2M", "P2P"},
        )

        self.assertEqual(actual_types, expected_types)

        # Collect Silver amount-band distribution.
        band_counts = {
            row["amount_band"]: row["count"]
            for row in (
                silver.groupBy("amount_band").count().collect()
            )
        }

        self.assertEqual(
            sum(band_counts.values()),
            49000,
        )

        print("\n===== US-12 SILVER METRICS =====")

        for name, value in metrics.items():
            print(f"{name}: {value}")

        print("\n===== TRANSACTION TYPES =====")

        for name, count in sorted(actual_types.items()):
            print(f"{name}: {count}")

        print("\n===== AMOUNT BAND DISTRIBUTION =====")

        for name, count in sorted(band_counts.items()):
            print(f"{name}: {count}")

        print(f"\nDuplicate pairs: {duplicate_pairs}")
        print(f"Invalid classifications: {invalid_classifications}")
        print(f"Silver columns: {len(silver.columns)}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
