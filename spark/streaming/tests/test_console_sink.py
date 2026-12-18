"""Tests for the reusable console streaming sink."""

import json
import time
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.streaming.console_sink import start_console_sink
from spark.streaming.json_parser import parse_transactions


class TestConsoleSink(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US15-ConsoleSink-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def mock_stream(self):
        stream = MagicMock()
        stream.isStreaming = True

        writer = stream.writeStream

        writer.format.return_value = writer
        writer.outputMode.return_value = writer
        writer.option.return_value = writer
        writer.trigger.return_value = writer

        return stream, writer

    def test_default_configuration(self):
        stream, writer = self.mock_stream()

        query = start_console_sink(stream)

        writer.format.assert_called_once_with("console")
        writer.outputMode.assert_called_once_with("append")

        writer.option.assert_any_call("numRows", 20)
        writer.option.assert_any_call("truncate", False)

        writer.trigger.assert_called_once_with(
            processingTime="5 seconds"
        )

        writer.start.assert_called_once_with()

        self.assertIs(query, writer.start.return_value)

    def test_custom_configuration(self):
        stream, writer = self.mock_stream()

        start_console_sink(
            stream,
            processing_time="2 seconds",
            num_rows=50,
            truncate=True,
        )

        writer.option.assert_any_call("numRows", 50)
        writer.option.assert_any_call("truncate", True)

        writer.trigger.assert_called_once_with(
            processingTime="2 seconds"
        )

    def test_reject_batch_dataframe(self):
        batch_df = self.spark.range(10)

        with self.assertRaisesRegex(
                ValueError,
                "requires a streaming DataFrame",
        ):
            start_console_sink(batch_df)

    def test_real_streaming_console_sink(self):

        event = {
            "tx_id": "TX-0000000001",
            "type": "P2M",
            "payer_wallet": "W-10001",
            "payee_id": "M-00001",
            "device_id": "D-10001",
            "city": "Rabat",
            "channel": "MOBILE",
            "status": "COMPLETED",
            "amount_mad": 125.50,
            "event_time": "2026-12-02T15:00:00Z",
        }

        second_event = {
            **event,
            "tx_id": "TX-0000000002",
            "amount_mad": 250.75,
        }

        with TemporaryDirectory() as directory:

            source = Path(directory) / "input"
            source.mkdir()

            for index, item in enumerate(
                    [event, second_event],
                    start=1,
            ):
                path = source / f"event-{index:02d}.json"

                path.write_text(
                    json.dumps(item) + "\n",
                    encoding="utf-8",
                    )

            raw_stream = (
                self.spark.readStream
                .format("text")
                .option("maxFilesPerTrigger", 1)
                .load(str(source))
                .select(
                    F.col("value").cast("binary")
                )
            )

            transactions = parse_transactions(raw_stream)

            query = start_console_sink(
                transactions,
                processing_time="1 second",
                num_rows=10,
            )

            try:
                deadline = time.monotonic() + 90

                while True:

                    if not query.isActive:
                        self.fail(
                            f"Streaming query stopped: "
                            f"{query.exception()}"
                        )

                    batches = [
                        progress
                        for progress in query.recentProgress
                        if progress["numInputRows"] > 0
                    ]

                    if len(batches) >= 2:
                        break

                    if time.monotonic() >= deadline:
                        self.fail(
                            "Timeout waiting for micro-batches"
                        )

                    time.sleep(1)

                counts = [
                    batch["numInputRows"]
                    for batch in batches
                ]

                self.assertEqual(counts, [1, 1])
                self.assertEqual(sum(counts), 2)

                self.assertIsNone(query.exception())

                print("\n===== CONSOLE SINK VALIDATION =====")
                print("Non-empty micro-batches:", len(batches))
                print("Processed transactions:", sum(counts))
                print("Rows per batch:", counts)

            finally:
                query.stop()

            self.assertFalse(query.isActive)
            self.assertIsNone(query.exception())

            print("Clean query shutdown: OK")


if __name__ == "__main__":
    unittest.main(verbosity=2)