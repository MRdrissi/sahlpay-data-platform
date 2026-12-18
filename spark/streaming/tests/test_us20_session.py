"""ST-20-04: Tests for wallet session window KPIs."""

import tempfile
import unittest

from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA

from spark.streaming.us20_kpi_contract import (
    WALLET_SESSION_SCHEMA,
)

from spark.streaming.us20_session import aggregate_wallet_sessions

from spark.streaming.tests.test_us20_tumbling import (
    BATCH_1,
    BATCH_2,
    BATCH_3,
    make_event,
    write_jsonl,
)


def assign_wallets(rows):
    """Assign reference wallets without mutating shared fixtures."""

    return [
        {
            **row,
            "payer_wallet": (
                "W-200" if row["city"] == "Casablanca"
                else "W-100"
            ),
        }
        for row in rows
    ]


SESSION_BATCH_1 = assign_wallets(BATCH_1)
SESSION_BATCH_2 = assign_wallets(BATCH_2)
SESSION_BATCH_3 = assign_wallets(BATCH_3)


EXPECTED = {
    ("W-100", "08:01", "08:09"): (
        480,
        3,
        Decimal("200.00"),
        Decimal("66.67"),
        2,
        1,
        Decimal("33.33"),
    ),
    ("W-200", "08:02", "08:07"): (
        300,
        1,
        Decimal("80.00"),
        Decimal("80.00"),
        1,
        0,
        Decimal("0.00"),
    ),
    ("W-100", "08:10", "08:15"): (
        300,
        1,
        Decimal("50.00"),
        Decimal("50.00"),
        0,
        0,
        Decimal("0.00"),
    ),
    ("W-100", "08:25", "08:30"): (
        300,
        1,
        Decimal("30.00"),
        Decimal("30.00"),
        1,
        0,
        Decimal("0.00"),
    ),
}


def as_session_dict(dataframe):
    """Convert session results into comparable UTC values."""

    normalized = dataframe.select(
        "payer_wallet",
        F.date_format("session_start", "HH:mm").alias("start"),
        F.date_format("session_end", "HH:mm").alias("end"),
        "session_duration_seconds",
        "event_count",
        "total_mad",
        "average_mad",
        "completed_count",
        "rejected_count",
        "rejection_rate",
    )

    return {
        (row.payer_wallet, row.start, row.end): (
            row.session_duration_seconds,
            row.event_count,
            row.total_mad,
            row.average_mad,
            row.completed_count,
            row.rejected_count,
            row.rejection_rate,
        )
        for row in normalized.collect()
    }


class TestUS20Session(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-US20-Session")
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
            prefix="us20-session-static-",
            ignore_cleanup_errors=True,
        )

        cls.addClassCleanup(fixture_dir.cleanup)

        fixture = Path(fixture_dir.name) / "transactions.jsonl"

        write_jsonl(
            fixture,
            SESSION_BATCH_1
            + SESSION_BATCH_2
            + SESSION_BATCH_3,
            )

        cls.transactions = (
            cls.spark.read
            .schema(SILVER_CLEAN_SCHEMA)
            .json(fixture.as_posix())
        )

    def test_static_results(self):
        """Verify session boundaries, durations and all KPIs."""

        result = aggregate_wallet_sessions(self.transactions)

        self.assertEqual(
            as_session_dict(result),
            EXPECTED,
        )

        print("\n===== US-20 SESSION KPIs =====")

        result.orderBy(
            "payer_wallet",
            "session_start",
        ).show(truncate=False)

    def test_each_event_counted_once(self):
        """Sessions must preserve input event counts."""

        result = aggregate_wallet_sessions(self.transactions)

        total = result.agg(
            F.sum("event_count").alias("total")
        ).first().total

        self.assertEqual(total, 6)
        self.assertEqual(result.count(), 4)

    def test_configurable_session_gap(self):
        """A larger gap merges two previously separate sessions."""

        result = aggregate_wallet_sessions(
            self.transactions,
            session_gap="7 minutes",
        )

        sessions = as_session_dict(result)

        self.assertEqual(len(sessions), 3)

        merged = sessions[
            ("W-100", "08:01", "08:17")
        ]

        self.assertEqual(merged[0], 960)
        self.assertEqual(merged[1], 4)
        self.assertEqual(merged[2], Decimal("250.00"))

    def test_output_schema(self):
        """Verify the declared session KPI contract."""

        result = aggregate_wallet_sessions(self.transactions)

        actual = [
            (field.name, field.dataType)
            for field in result.schema.fields
        ]

        expected = [
            (field.name, field.dataType)
            for field in WALLET_SESSION_SCHEMA.fields
        ]

        self.assertEqual(actual, expected)

    def test_missing_column(self):
        """Reject an invalid Silver input."""

        with self.assertRaisesRegex(ValueError, "payer_wallet"):
            aggregate_wallet_sessions(
                self.transactions.drop("payer_wallet")
            )

    def test_streaming_append(self):
        """Compare finalized streaming sessions with batch."""

        with tempfile.TemporaryDirectory(
                prefix="us20-session-stream-",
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

            result = aggregate_wallet_sessions(stream)

            self.assertTrue(result.isStreaming)

            query_name = "us20_session_validation"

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

                publish_batch(1, SESSION_BATCH_1)

                self.assertEqual(
                    self.spark.table(query_name).count(),
                    0,
                )

                publish_batch(2, SESSION_BATCH_2)
                publish_batch(3, SESSION_BATCH_3)

                # Advance the watermark beyond the final
                # reference session, ending at 08:30.
                publish_batch(4, [
                    make_event(
                        9, 45, "Fes", "COMPLETED", 10
                    ),
                ])

                publish_batch(5, [
                    make_event(
                        10, 46, "Fes", "COMPLETED", 10
                    ),
                ])

                persisted = self.spark.table(query_name)

                self.assertEqual(
                    as_session_dict(persisted),
                    EXPECTED,
                )

                print("\n===== SESSION STREAMING VALIDATION =====")
                print("Output mode: append")
                print("Final sessions:", persisted.count())

                persisted.orderBy(
                    "payer_wallet",
                    "session_start",
                ).show(truncate=False)

            finally:

                query.stop()
                self.spark.catalog.dropTempView(query_name)


if __name__ == "__main__":
    unittest.main(verbosity=2)