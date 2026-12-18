"""ST-20-01: Tests for KPI contracts and shared metrics.

Tests run on deterministic Silver DataFrames without Kafka
or MinIO.
"""

import unittest

from datetime import datetime, date, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA

from spark.streaming.us20_kpi_contract import (
    EVENT_TIME_COLUMN,
    KPI_WATERMARK,
    TUMBLING_DURATION,
    SLIDING_DURATION,
    SLIDING_STEP,
    SESSION_GAP,
    KPI_METRIC_FIELDS,
    KPI_CITY_TUMBLING_SCHEMA,
    KPI_CITY_SLIDING_SCHEMA,
    WALLET_SESSION_SCHEMA,
    check_kpi_input,
    kpi_metrics,
)


def make_transaction(index, city, status, amount):
    """Create a deterministic Silver transaction."""

    return {
        "tx_id": f"TX-{index:010d}",
        "type": "P2M",
        "payer_wallet": f"W-{index:05d}",
        "payee_id": "M-001",
        "device_id": "D-001",
        "city": city,
        "channel": "APP",
        "status": status,
        "amount_mad": Decimal(amount),
        "event_time": datetime(
            2026, 11, 7, 8, 0, 0,
            tzinfo=timezone.utc,
        ),
        "merchant_name": "Reference merchant",
        "merchant_category": "Retail",
        "amount_band": "micro",
        "event_date": date(2026, 11, 7),
    }


class TestUS20KPIContract(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US20-KPI-Contract")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

        rows = [
            make_transaction(1, "Rabat", "COMPLETED", "10.00"),
            make_transaction(2, "Rabat", "REJECTED", "20.01"),
            make_transaction(3, "Rabat", "AUTHORIZED", "30.01"),
            make_transaction(4, "Rabat", "COMPLETED", "1.00"),
            make_transaction(5, "Casablanca", "REJECTED", "10.00"),
            make_transaction(6, "Casablanca", "COMPLETED", "20.00"),
            make_transaction(7, "Casablanca", "INITIATED", "30.00"),
        ]

        cls.silver = cls.spark.createDataFrame(
            rows,
            schema=SILVER_CLEAN_SCHEMA,
        )

    def test_window_parameters(self):
        """Verify the required window configuration."""

        self.assertEqual(EVENT_TIME_COLUMN, "event_time")
        self.assertEqual(KPI_WATERMARK, "10 minutes")
        self.assertEqual(TUMBLING_DURATION, "10 minutes")
        self.assertEqual(SLIDING_DURATION, "10 minutes")
        self.assertEqual(SLIDING_STEP, "5 minutes")
        self.assertEqual(SESSION_GAP, "5 minutes")

    def test_output_contracts(self):
        """Verify the three output schemas."""

        metric_names = [
            "event_count",
            "total_mad",
            "average_mad",
            "completed_count",
            "rejected_count",
            "rejection_rate",
        ]

        city_fields = [
            "window_start",
            "window_end",
            "city",
        ]

        session_fields = [
            "session_start",
            "session_end",
            "payer_wallet",
            "session_duration_seconds",
        ]

        self.assertEqual(
            KPI_CITY_TUMBLING_SCHEMA.fieldNames(),
            city_fields + metric_names,
            )

        self.assertEqual(
            KPI_CITY_SLIDING_SCHEMA.fieldNames(),
            city_fields + metric_names,
            )

        self.assertEqual(
            WALLET_SESSION_SCHEMA.fieldNames(),
            session_fields + metric_names,
            )

        for schema in (
                KPI_CITY_TUMBLING_SCHEMA,
                KPI_CITY_SLIDING_SCHEMA,
                WALLET_SESSION_SCHEMA,
        ):
            self.assertEqual(
                schema.fields[-len(KPI_METRIC_FIELDS):],
                list(KPI_METRIC_FIELDS),
            )

    def test_valid_silver_input(self):
        """Accept a DataFrame following the Silver contract."""

        check_kpi_input(self.silver)

        # Partitioned Parquet reads may change column order.
        reordered = self.silver.select(
            *reversed(self.silver.columns)
        )

        check_kpi_input(reordered)

    def test_missing_input_column(self):
        """Reject incomplete Silver inputs."""

        invalid = self.silver.drop("event_time")

        with self.assertRaisesRegex(ValueError, "event_time"):
            check_kpi_input(invalid)

    def test_invalid_input_type(self):
        """Reject an invalid Silver data type."""

        invalid = self.silver.withColumn(
            "amount_mad",
            F.col("amount_mad").cast("string"),
        )

        with self.assertRaisesRegex(ValueError, "amount_mad"):
            check_kpi_input(invalid)

    def test_kpi_values_by_city(self):
        """Verify all KPI values and HALF_UP rounding."""

        result = (
            self.silver
            .groupBy("city")
            .agg(*kpi_metrics())
        )

        actual = {
            row.city: (
                row.event_count,
                row.total_mad,
                row.average_mad,
                row.completed_count,
                row.rejected_count,
                row.rejection_rate,
            )
            for row in result.collect()
        }

        expected = {
            "Rabat": (
                4,
                Decimal("61.02"),
                Decimal("15.26"),
                2,
                1,
                Decimal("25.00"),
            ),
            "Casablanca": (
                3,
                Decimal("60.00"),
                Decimal("20.00"),
                1,
                1,
                Decimal("33.33"),
            ),
        }

        self.assertEqual(actual, expected)

        print("\n===== US-20 KPI METRICS =====")

        result.orderBy("city").show(truncate=False)

    def test_metric_data_types(self):
        """Verify actual metric types against the contract."""

        result = self.silver.agg(*kpi_metrics())

        actual = [
            (field.name, field.dataType)
            for field in result.schema.fields
        ]

        expected = [
            (field.name, field.dataType)
            for field in KPI_METRIC_FIELDS
        ]

        self.assertEqual(actual, expected)

    def test_rejection_rate_boundaries(self):
        """Verify zero and one hundred percent rejection."""

        result = (
            self.silver
            .groupBy("status")
            .agg(*kpi_metrics())
        )

        rates = {
            row.status: row.rejection_rate
            for row in result.collect()
        }

        self.assertEqual(
            rates["COMPLETED"],
            Decimal("0.00"),
        )

        self.assertEqual(
            rates["REJECTED"],
            Decimal("100.00"),
        )

    def test_empty_dataframe(self):
        """An empty input must not cause division by zero."""

        row = (
            self.silver
            .limit(0)
            .agg(*kpi_metrics())
            .first()
        )

        self.assertEqual(row.event_count, 0)
        self.assertEqual(row.completed_count, 0)
        self.assertEqual(row.rejected_count, 0)

        self.assertIsNone(row.total_mad)
        self.assertIsNone(row.average_mad)
        self.assertIsNone(row.rejection_rate)


if __name__ == "__main__":
    unittest.main(verbosity=2)