"""Deterministic integration tests for the Bronze JSON sink."""

import json
import tempfile
import unittest

from collections import Counter
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    TIMESTAMP_FORMAT,
    TIMEZONE,
)

from spark.streaming.us16_bronze_sink import (
    BRONZE_RAW_PATH,
    BRONZE_CHECKPOINT_PATH,
    start_bronze_sink,
)


class TestBronzeSink(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US16-BronzeSink-Tests")
            .config("spark.sql.session.timeZone", TIMEZONE)
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.source = self.root / "source"
        self.destination = self.root / "bronze"
        self.checkpoint = self.root / "checkpoint"

        self.source.mkdir()

    @staticmethod
    def make_event(**overrides):
        event = {
            "tx_id": "TX-001",
            "type": "P2M",
            "payer_wallet": "W-001",
            "payee_id": "M-001",
            "device_id": "DEV-001",
            "city": "Rabat",
            "channel": "APP",
            "status": "COMPLETED",
            "amount_mad": 150.25,
            "event_time": "2026-12-01T10:00:00Z",
        }

        event.update(overrides)

        return event

    def write_source_file(self, filename, events):
        path = self.source / filename

        with path.open("w", encoding="utf-8") as file:
            for event in events:
                file.write(json.dumps(event) + "\n")

    def create_stream(self):
        return (
            self.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("timestampFormat", TIMESTAMP_FORMAT)
            .option("timeZone", TIMEZONE)
            .option("mode", "FAILFAST")
            .option("maxFilesPerTrigger", 1)
            .json(self.source.as_uri())
        )

    def run_sink(self, stream):
        query = start_bronze_sink(
            stream,
            checkpoint_path=self.checkpoint.as_uri(),
            destination_path=self.destination.as_uri(),
            available_now=True,
        )

        try:
            self.assertTrue(
                query.awaitTermination(120),
                "Streaming query did not terminate.",
            )

            self.assertIsNone(query.exception())

        finally:
            if query.isActive:
                query.stop()

    def read_output_events(self):
        files = list(self.destination.rglob("*.json"))

        self.assertGreater(
            len(files), 0,
            "No JSON output files generated.",
        )

        events = []

        for path in files:
            with path.open("r", encoding="utf-8") as file:
                for line in file:
                    if line.strip():
                        events.append(
                            json.loads(
                                line,
                                parse_float=Decimal,
                            )
                        )

        return events

    def assert_events_equal(self, actual, expected):
        fields = TRANSACTION_SCHEMA.fieldNames()

        for event in actual:
            self.assertEqual(
                set(event.keys()),
                set(fields),
            )

        normalized_expected = [
            json.loads(
                json.dumps(event),
                parse_float=Decimal,
            )
            for event in expected
        ]

        actual_rows = Counter(
            tuple(event[field] for field in fields)
            for event in actual
        )

        expected_rows = Counter(
            tuple(event[field] for field in fields)
            for event in normalized_expected
        )

        self.assertEqual(actual_rows, expected_rows)

    def test_default_configuration(self):
        stream = MagicMock()
        stream.isStreaming = True

        projected = stream.select.return_value

        writer = projected.writeStream.format.return_value

        writer.outputMode.return_value = writer
        writer.option.return_value = writer

        result = start_bronze_sink(stream)

        self.assertEqual(
            BRONZE_RAW_PATH,
            "s3a://lake/bronze/transactions_raw/",
        )

        self.assertEqual(
            BRONZE_CHECKPOINT_PATH,
            "s3a://lake/checkpoints/bronze_transactions/",
        )

        stream.select.assert_called_once_with(
            *TRANSACTION_SCHEMA.fieldNames()
        )

        projected.writeStream.format.assert_called_once_with(
            "json"
        )

        writer.outputMode.assert_called_once_with(
            "append"
        )

        writer.option.assert_any_call(
            "path", BRONZE_RAW_PATH
        )

        writer.option.assert_any_call(
            "checkpointLocation", BRONZE_CHECKPOINT_PATH
        )

        writer.option.assert_any_call(
            "ignoreNullFields", "false"
        )

        writer.trigger.assert_not_called()
        writer.start.assert_called_once_with()

        self.assertIs(result, writer.start.return_value)

    def test_reject_batch_dataframe(self):
        batch_df = self.spark.range(1)

        with self.assertRaisesRegex(
                ValueError,
                "requires a streaming DataFrame",
        ):
            start_bronze_sink(
                batch_df,
                checkpoint_path=self.checkpoint.as_uri(),
                destination_path=self.destination.as_uri(),
            )

    def test_preserve_contract_and_raw_events(self):
        valid_event = self.make_event()

        invalid_event = self.make_event(
            tx_id="TX-002",
            type="UNKNOWN",
            city="UnknownCity",
            amount_mad=-50,
            status="INVALID",
        )

        null_event = self.make_event(
            tx_id="TX-003",
            city=None,
            amount_mad=None,
            device_id=None,
            event_time=None,
        )

        expected = [
            valid_event,
            dict(valid_event),
            invalid_event,
            null_event,
        ]

        self.write_source_file(
            "batch-01.json", expected
        )

        stream = self.create_stream()

        # Technical metadata must not become part
        # of the ten-field Bronze event contract.
        stream = stream.withColumn(
            "technical_metadata",
            F.lit("test-source"),
        )

        self.assertTrue(stream.isStreaming)

        self.run_sink(stream)

        actual = self.read_output_events()

        self.assertEqual(len(actual), 4)

        self.assert_events_equal(actual, expected)

    def test_append_preserves_existing_events(self):
        first_batch = [
            self.make_event(tx_id="TX-001"),
            self.make_event(tx_id="TX-002"),
        ]

        self.write_source_file(
            "batch-01.json", first_batch
        )

        self.run_sink(self.create_stream())

        first_output = self.read_output_events()

        self.assertEqual(len(first_output), 2)

        self.assert_events_equal(
            first_output, first_batch
        )

        second_batch = [
            self.make_event(
                tx_id="TX-003",
                event_time="2025-01-01T08:00:00Z",
            ),
            dict(first_batch[0]),
        ]

        self.write_source_file(
            "batch-02.json", second_batch
        )

        # Resume using the same source, destination
        # and checkpoint.
        self.run_sink(self.create_stream())

        final_output = self.read_output_events()

        self.assertEqual(len(final_output), 4)

        self.assert_events_equal(
            final_output,
            first_batch + second_batch,
            )

    def test_custom_destination_requires_isolated_checkpoint(self):
        stream = MagicMock()
        stream.isStreaming = True

        with self.assertRaisesRegex(
                ValueError,
                "requires an isolated checkpoint path",
        ):
            start_bronze_sink(
                stream,
                destination_path=self.destination.as_uri(),
            )

        stream.select.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)