"""ST-20-03: Tests for city sliding window KPIs."""

import tempfile
import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA

from spark.streaming.us20_kpi_contract import (
    KPI_CITY_SLIDING_SCHEMA,
)

from spark.streaming.us20_sliding import aggregate_city_sliding

from spark.streaming.tests.test_us20_tumbling import (
    BATCH_1,
    BATCH_2,
    BATCH_3,
    make_event,
    write_jsonl,
    as_dict,
)


RABAT_EARLY = (
    3,
    Decimal("200.00"),
    Decimal("66.67"),
    2,
    1,
    Decimal("33.33"),
)

CASABLANCA_EARLY = (
    1,
    Decimal("80.00"),
    Decimal("80.00"),
    1,
    0,
    Decimal("0.00"),
)

RABAT_INITIATED = (
    1,
    Decimal("50.00"),
    Decimal("50.00"),
    0,
    0,
    Decimal("0.00"),
)

RABAT_COMPLETED = (
    1,
    Decimal("30.00"),
    Decimal("30.00"),
    1,
    0,
    Decimal("0.00"),
)


EXPECTED = {
    ("07:55", "08:05", "Rabat"): RABAT_EARLY,
    ("07:55", "08:05", "Casablanca"): CASABLANCA_EARLY,

    ("08:00", "08:10", "Rabat"): RABAT_EARLY,
    ("08:00", "08:10", "Casablanca"): CASABLANCA_EARLY,

    ("08:05", "08:15", "Rabat"): RABAT_INITIATED,
    ("08:10", "08:20", "Rabat"): RABAT_INITIATED,

    ("08:20", "08:30", "Rabat"): RABAT_COMPLETED,
    ("08:25", "08:35", "Rabat"): RABAT_COMPLETED,
}


class TestUS20Sliding(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US20-Sliding")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config(
                "spark.sql.streaming.noDataMicroBatches.enabled",
                "true",
            )
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

        fixture_dir = tempfile.TemporaryDirectory(
            prefix="us20-sliding-static-",
            ignore_cleanup_errors=True,
        )

        cls.addClassCleanup(fixture_dir.cleanup)

        fixture = Path(fixture_dir.name) / "transactions.jsonl"

        write_jsonl(
            fixture,
            BATCH_1 + BATCH_2 + BATCH_3,
            )

        cls.transactions = (
            cls.spark.read
            .schema(SILVER_CLEAN_SCHEMA)
            .json(fixture.as_posix())
        )

    def test_static_results(self):
        """Verify all eight expected window/city combinations."""

        result = aggregate_city_sliding(self.transactions)

        self.assertEqual(as_dict(result), EXPECTED)

        print("\n===== US-20 SLIDING KPIs =====")

        result.orderBy(
            "window_start",
            "city",
        ).show(truncate=False)

    def test_overlapping_windows(self):
        """Each input event contributes to two windows."""

        result = aggregate_city_sliding(self.transactions)

        total = result.agg(
            F.sum("event_count").alias("total")
        ).first().total

        self.assertEqual(total, 12)
        self.assertEqual(result.count(), 8)

        print("\nInput events: 6")
        print("Sliding window occurrences:", total)

    def test_output_schema(self):
        """Verify output column order and data types."""

        result = aggregate_city_sliding(self.transactions)

        actual = [
            (field.name, field.dataType)
            for field in result.schema.fields
        ]

        expected = [
            (field.name, field.dataType)
            for field in KPI_CITY_SLIDING_SCHEMA.fields
        ]

        self.assertEqual(actual, expected)

    def test_missing_column(self):
        """Reject invalid Silver inputs."""

        with self.assertRaisesRegex(ValueError, "event_time"):
            aggregate_city_sliding(
                self.transactions.drop("event_time")
            )

    def test_streaming_append(self):
        """Verify final sliding aggregates in append mode."""

        with tempfile.TemporaryDirectory(
                prefix="us20-sliding-stream-",
                ignore_cleanup_errors=True,
        ) as directory:

            root = Path(directory)
            source = root / "source"
            checkpoint = root / "checkpoint"

            source.mkdir()

            stream = (
                self.spark.readStream
                .schema(SILVER_CLEAN_SCHEMA)
                .option("maxFilesPerTrigger", 1)
                .json(source.as_posix())
            )

            result = aggregate_city_sliding(stream)

            self.assertTrue(result.isStreaming)

            query_name = "us20_sliding_validation"

            query = (
                result.writeStream
                .format("memory")
                .queryName(query_name)
                .outputMode("append")
                .option(
                    "checkpointLocation",
                    checkpoint.as_posix(),
                )
                .start()
            )

            def publish_batch(index, rows):

                temporary = root / f"batch-{index}.jsonl"

                write_jsonl(temporary, rows)

                temporary.replace(
                    source / f"batch-{index}.jsonl"
                )

                query.processAllAvailable()

            try:

                publish_batch(1, BATCH_1)

                self.assertEqual(
                    self.spark.table(query_name).count(),
                    0,
                )

                publish_batch(2, BATCH_2)
                publish_batch(3, BATCH_3)

                # Advance event time beyond the last window
                # of the reference fixture, ending at 08:35.
                publish_batch(4, [
                    make_event(
                        9, 50, "Fes", "COMPLETED", 10
                    ),
                ])

                publish_batch(5, [
                    make_event(
                        10, 51, "Fes", "COMPLETED", 10
                    ),
                ])

                persisted = self.spark.table(query_name)

                actual = as_dict(persisted)

                # Clock-advancing events belong to windows
                # that are still open and not yet emitted.
                self.assertEqual(actual, EXPECTED)

                print("\n===== SLIDING STREAMING VALIDATION =====")
                print("Output mode: append")
                print("Final KPI rows:", len(actual))

                persisted.orderBy(
                    "window_start",
                    "city",
                ).show(truncate=False)

            finally:

                query.stop()
                self.spark.catalog.dropTempView(query_name)


if __name__ == "__main__":
    unittest.main(verbosity=2)