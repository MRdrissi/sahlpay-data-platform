"""Tests for the US-17 complete-mode console (no Kafka needed)."""

import json
import shutil
import tempfile
import unittest

from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.streaming.us17_console import (
    build_city_status_view,
    start_city_status_console,
)


def event(tx_id, city, status, amount, second):
    return {
        "tx_id": tx_id,
        "type": "P2M",
        "payer_wallet": "W-10001",
        "payee_id": "M-001",
        "device_id": "D-10001",
        "city": city,
        "channel": "APP",
        "status": status,
        "amount_mad": amount,
        "event_time": f"2026-11-07T08:00:{second:02d}Z",
    }


# Micro-batch 1: 3 Rabat COMPLETED + 1 Fes REJECTED.
BATCH_1 = [
    event("TX-0000000001", "Rabat", "COMPLETED", 100.00, 1),
    event("TX-0000000002", "Rabat", "COMPLETED", 50.00, 2),
    event("TX-0000000003", "Rabat", "COMPLETED", 30.00, 3),
    event("TX-0000000004", "Fes", "REJECTED", 20.00, 4),
]

# Micro-batch 2: 2 more Rabat COMPLETED + 1 new group.
BATCH_2 = [
    event("TX-0000000005", "Rabat", "COMPLETED", 10.00, 5),
    event("TX-0000000006", "Rabat", "COMPLETED", 10.00, 6),
    event("TX-0000000007", "Agadir", "INITIATED", 75.50, 7),
]


def write_jsonl(path, events):
    path.write_text(
        "\n".join(json.dumps(e) for e in events) + "\n",
        encoding="utf-8",
    )


class TestUS17Console(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US17-Console-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def file_stream(self):
        """Stream reading one JSONL file per micro-batch."""

        source = Path(tempfile.mkdtemp(prefix="us17-console-"))
        self.addCleanup(shutil.rmtree, source, True)

        return source, (
            self.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(source))
        )

    def test_state_accumulates_across_micro_batches(self):
        source, stream = self.file_stream()
        checkpoint = tempfile.mkdtemp(prefix="us17-console-ckpt-")
        self.addCleanup(shutil.rmtree, checkpoint, True)

        query = (
            build_city_status_view(stream)
            .writeStream
            .format("memory")
            .queryName("us17_console_state")
            .outputMode("complete")
            .option("checkpointLocation", checkpoint)
            .start()
        )
        self.addCleanup(query.stop)

        write_jsonl(source / "01.jsonl", BATCH_1)
        query.processAllAvailable()
        after_1 = self.spark.table("us17_console_state").collect()

        write_jsonl(source / "02.jsonl", BATCH_2)
        query.processAllAvailable()
        after_2 = self.spark.table("us17_console_state").collect()

        rabat_1 = [r for r in after_1 if r["city"] == "Rabat"][0]
        rabat_2 = [r for r in after_2 if r["city"] == "Rabat"][0]

        # Batch 1 alone, then batch 1 + batch 2 (state kept).
        self.assertEqual(rabat_1["event_count"], 3)
        self.assertEqual(rabat_1["total_mad"], Decimal("180.00"))
        self.assertEqual(rabat_2["event_count"], 5)
        self.assertEqual(rabat_2["total_mad"], Decimal("200.00"))
        self.assertEqual(rabat_2["average_mad"], Decimal("40.00"))

        # Complete mode: the full table, groups from both batches.
        self.assertEqual(len(after_2), 3)
        self.assertEqual(
            sum(r["event_count"] for r in after_2), 7
        )

    def test_complete_view_is_sorted(self):
        source, stream = self.file_stream()
        checkpoint = tempfile.mkdtemp(prefix="us17-console-sort-")
        self.addCleanup(shutil.rmtree, checkpoint, True)

        write_jsonl(source / "01.jsonl", BATCH_1 + BATCH_2)

        query = (
            build_city_status_view(stream)
            .writeStream
            .format("memory")
            .queryName("us17_console_sorted")
            .outputMode("complete")
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        keys = [
            (r["city"], r["status"])
            for r in self.spark.table("us17_console_sorted").collect()
        ]

        self.assertEqual(
            keys,
            [
                ("Agadir", "INITIATED"),
                ("Fes", "REJECTED"),
                ("Rabat", "COMPLETED"),
            ],
        )

    def test_console_configuration(self):
        writer = MagicMock()
        for method in ("format", "outputMode", "option", "trigger"):
            getattr(writer, method).return_value = writer

        stream = MagicMock()
        stream.isStreaming = True

        view = MagicMock()
        view.writeStream = writer

        import spark.streaming.us17_console as module

        original = module.build_city_status_view
        module.build_city_status_view = lambda _: view
        self.addCleanup(
            setattr, module, "build_city_status_view", original
        )

        start_city_status_console(stream)

        writer.format.assert_called_once_with("console")
        writer.outputMode.assert_called_once_with("complete")
        writer.option.assert_any_call("numRows", 50)
        writer.option.assert_any_call("truncate", False)
        writer.trigger.assert_called_once_with(
            processingTime="5 seconds"
        )
        writer.start.assert_called_once_with()

    def test_static_dataframe_rejected(self):
        static = self.spark.createDataFrame([], TRANSACTION_SCHEMA)

        with self.assertRaises(ValueError):
            start_city_status_console(static)

    def test_real_console_query_runs(self):
        source, stream = self.file_stream()
        write_jsonl(source / "01.jsonl", BATCH_1)

        query = start_city_status_console(
            stream, processing_time="1 second"
        )
        self.addCleanup(query.stop)

        query.processAllAvailable()

        self.assertTrue(query.isActive)
        self.assertGreaterEqual(len(query.recentProgress), 1)
        self.assertEqual(
            sum(p["numInputRows"] for p in query.recentProgress), 4
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
