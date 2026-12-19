"""ST-20-02: Tests for city tumbling window KPIs."""

import json
import tempfile
import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA

from spark.streaming.us20_kpi_contract import (
    KPI_CITY_TUMBLING_SCHEMA,
)

from spark.streaming.us20_tumbling import aggregate_city_tumbling


def make_event(index, minute, city, status, amount):
    """Build a deterministic event following the Silver contract."""

    return {
        "tx_id": f"TX-{index:010d}",
        "type": "P2M",
        "payer_wallet": f"W-{index:05d}",
        "payee_id": "M-001",
        "device_id": "D-001",
        "city": city,
        "channel": "APP",
        "status": status,
        "amount_mad": amount,
        "event_time": f"2026-11-07T08:{minute:02d}:00Z",
        "merchant_name": "Reference merchant",
        "merchant_category": "Retail",
        "amount_band": "micro" if amount < 50 else "standard",
        "event_date": "2026-11-07",
    }


# Initial events.
BATCH_1 = [
    make_event(1, 1, "Rabat", "COMPLETED", 100),
    make_event(2, 4, "Rabat", "REJECTED", 60),
    make_event(3, 2, "Casablanca", "COMPLETED", 80),
]

# Out-of-order event and exact window boundary.
BATCH_2 = [
    make_event(4, 3, "Rabat", "COMPLETED", 40),
    make_event(5, 10, "Rabat", "INITIATED", 50),
]

# Advance the watermark.
BATCH_3 = [
    make_event(6, 25, "Rabat", "COMPLETED", 30),
]

BATCH_4 = [
    make_event(7, 26, "Rabat", "COMPLETED", 10),
]

# Too late for the already closed first window.
LATE_BATCH = [
    make_event(8, 5, "Rabat", "COMPLETED", 999),
]


EXPECTED = {
    ("08:00", "08:10", "Rabat"): (
        3,
        Decimal("200.00"),
        Decimal("66.67"),
        2,
        1,
        Decimal("33.33"),
    ),
    ("08:00", "08:10", "Casablanca"): (
        1,
        Decimal("80.00"),
        Decimal("80.00"),
        1,
        0,
        Decimal("0.00"),
    ),
    ("08:10", "08:20", "Rabat"): (
        1,
        Decimal("50.00"),
        Decimal("50.00"),
        0,
        0,
        Decimal("0.00"),
    ),
    ("08:20", "08:30", "Rabat"): (
        1,
        Decimal("30.00"),
        Decimal("30.00"),
        1,
        0,
        Decimal("0.00"),
    ),
}


def write_jsonl(path, rows):
    """Write deterministic JSON Lines."""

    with path.open("w", encoding="utf-8") as file:
        for row in rows:
            file.write(json.dumps(row) + "\n")


def as_dict(dataframe):
    """Convert KPI results to comparable values in UTC."""

    normalized = dataframe.select(
        F.date_format("window_start", "HH:mm").alias("start"),
        F.date_format("window_end", "HH:mm").alias("end"),
        "city",
        "event_count",
        "total_mad",
        "average_mad",
        "completed_count",
        "rejected_count",
        "rejection_rate",
    )

    return {
        (row.start, row.end, row.city): (
            row.event_count,
            row.total_mad,
            row.average_mad,
            row.completed_count,
            row.rejected_count,
            row.rejection_rate,
        )
        for row in normalized.collect()
    }


class TestUS20Tumbling(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US20-Tumbling")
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
            prefix="us20-tumbling-static-",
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
        """Verify all expected city and window metrics."""

        result = aggregate_city_tumbling(self.transactions)

        self.assertEqual(
            as_dict(result),
            EXPECTED,
        )

        print("\n===== US-20 TUMBLING KPIs =====")

        result.orderBy(
            "window_start",
            "city",
        ).show(truncate=False)

    def test_each_event_counted_once(self):
        """Tumbling windows must not duplicate events."""

        result = aggregate_city_tumbling(self.transactions)

        total = result.agg(
            F.sum("event_count").alias("total")
        ).first().total

        self.assertEqual(total, 6)

    def test_output_schema(self):
        """Verify output column order and data types."""

        result = aggregate_city_tumbling(self.transactions)

        actual = [
            (field.name, field.dataType)
            for field in result.schema.fields
        ]

        expected = [
            (field.name, field.dataType)
            for field in KPI_CITY_TUMBLING_SCHEMA.fields
        ]

        self.assertEqual(actual, expected)

    def test_missing_column(self):
        """Reject an incomplete Silver DataFrame."""

        with self.assertRaisesRegex(ValueError, "event_time"):
            aggregate_city_tumbling(
                self.transactions.drop("event_time")
            )

    def test_streaming_append_and_watermark(self):
        """Verify append mode, accepted late data and rejection
        of events belonging to a closed window.
        """

        with tempfile.TemporaryDirectory(
                prefix="us20-tumbling-stream-",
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

            result = aggregate_city_tumbling(stream)

            self.assertTrue(result.isStreaming)

            query_name = "us20_tumbling_validation"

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

                # Window 08:00 - 08:10 is still open.
                publish_batch(1, BATCH_1)

                self.assertEqual(
                    self.spark.table(query_name).count(),
                    0,
                )

                # Event at 08:03 arrives after 08:04.
                # It must still be included.
                publish_batch(2, BATCH_2)

                self.assertEqual(
                    self.spark.table(query_name).count(),
                    0,
                )

                # Advance the watermark past 08:10.
                publish_batch(3, BATCH_3)
                publish_batch(4, BATCH_4)

                expected_closed = {
                    key: value
                    for key, value in EXPECTED.items()
                    if key[0] == "08:00"
                }

                before = as_dict(
                    self.spark.table(query_name)
                )

                self.assertEqual(before, expected_closed)

                last_batch_id = max(
                    progress["batchId"]
                    for progress in query.recentProgress
                )

                # Event at 08:05 reaches an already closed window.
                publish_batch(5, LATE_BATCH)

                after = as_dict(
                    self.spark.table(query_name)
                )

                self.assertEqual(after, before)

                dropped = sum(
                    operator.get(
                        "numRowsDroppedByWatermark",
                        0,
                    )
                    for progress in query.recentProgress
                    if progress["batchId"] > last_batch_id
                    for operator in progress.get(
                        "stateOperators",
                        [],
                    )
                )

                self.assertEqual(dropped, 1)

                print("\n===== STREAMING VALIDATION =====")
                print("Output mode: append")
                print("Closed window rows:", len(after))
                print("Late events dropped:", dropped)

                print("\n===== FINAL WINDOW RESULTS =====")

                self.spark.table(query_name).orderBy(
                    "window_start",
                    "city",
                ).show(truncate=False)

            finally:

                query.stop()
                self.spark.catalog.dropTempView(query_name)


if __name__ == "__main__":
    unittest.main(verbosity=2)