"""Tests for the US-17 10-minute watermark (no Kafka needed)."""

import json
import shutil
import tempfile
import unittest

from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.streaming.us17_aggregations import (
    aggregate_by_city_status,
    aggregate_with_watermark,
)


def event(tx_id, city, status, amount, hhmm):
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
        "event_time": f"2026-11-07T{hhmm}:00Z",
    }


# Windows of 5 minutes: [08:00, 08:05) and [08:05, 08:10).
EARLY = [
    event("TX-0000000001", "Rabat", "COMPLETED", 100.00, "08:01"),
    event("TX-0000000002", "Rabat", "COMPLETED", 50.00, "08:03"),
    event("TX-0000000003", "Fes", "REJECTED", 20.00, "08:02"),
    event("TX-0000000004", "Rabat", "COMPLETED", 30.00, "08:07"),
]

# Max event_time 08:30 -> watermark 08:20 closes both windows.
LATER = [
    event("TX-0000000005", "Rabat", "COMPLETED", 10.00, "08:30"),
]


def at(hhmm):
    hour, minute = map(int, hhmm.split(":"))
    return datetime(2026, 11, 7, hour, minute)


def write_jsonl(path, events):
    path.write_text(
        "\n".join(json.dumps(e) for e in events) + "\n",
        encoding="utf-8",
    )


def as_dict(rows):
    return {
        (row["window_start"], row["city"], row["status"]): (
            row["event_count"],
            row["total_mad"],
        )
        for row in rows
    }


class TestUS17Watermark(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US17-Watermark-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def temp_dir(self, prefix):
        path = Path(tempfile.mkdtemp(prefix=prefix))
        self.addCleanup(shutil.rmtree, path, True)
        return path

    def file_stream(self):
        source = self.temp_dir("us17-wm-source-")
        return source, (
            self.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(source))
        )

    def static_events(self, events):
        source = self.temp_dir("us17-wm-static-")
        write_jsonl(source / "events.jsonl", events)
        return self.spark.read.schema(TRANSACTION_SCHEMA).json(str(source))

    def test_five_minute_windows(self):
        result = aggregate_with_watermark(self.static_events(EARLY))

        self.assertEqual(
            as_dict(result.collect()),
            {
                (at("08:00"), "Rabat", "COMPLETED"): (2, Decimal("150.00")),
                (at("08:00"), "Fes", "REJECTED"): (1, Decimal("20.00")),
                (at("08:05"), "Rabat", "COMPLETED"): (1, Decimal("30.00")),
            },
        )

    def test_output_columns(self):
        result = aggregate_with_watermark(self.static_events(EARLY))

        self.assertEqual(
            result.columns,
            [
                "window_start", "window_end", "city", "status",
                "event_count", "total_mad", "average_mad",
            ],
        )

    def test_custom_window_duration(self):
        result = aggregate_with_watermark(
            self.static_events(EARLY), window_duration="10 minutes"
        )
        rows = result.collect()

        self.assertTrue(
            all(
                (r["window_end"] - r["window_start"]).seconds == 600
                for r in rows
            )
        )
        # 08:01, 08:03 and 08:07 now fall in the same window.
        rabat = [r for r in rows if r["city"] == "Rabat"][0]
        self.assertEqual(rabat["event_count"], 3)

    def test_watermark_in_streaming_plan(self):
        _, stream = self.file_stream()
        plan = (
            aggregate_with_watermark(stream)
            ._jdf.queryExecution().logical().toString()
        )

        self.assertIn("EventTimeWatermark", plan)
        self.assertIn("10 minutes", plan)

    def test_append_rejected_without_watermark(self):
        _, stream = self.file_stream()
        checkpoint = self.temp_dir("us17-wm-nowm-")

        with self.assertRaises(AnalysisException):
            (
                aggregate_by_city_status(stream)
                .writeStream
                .format("memory")
                .queryName("us17_no_watermark")
                .outputMode("append")
                .option("checkpointLocation", str(checkpoint))
                .start()
            )

    def test_append_emits_window_once_watermark_passes(self):
        source, stream = self.file_stream()
        checkpoint = self.temp_dir("us17-wm-append-")

        query = (
            aggregate_with_watermark(stream)
            .writeStream
            .format("memory")
            .queryName("us17_append")
            .outputMode("append")
            .option("checkpointLocation", str(checkpoint))
            .start()
        )
        self.addCleanup(query.stop)

        # Max 08:07 -> watermark 07:57: no window is final yet.
        write_jsonl(source / "01.jsonl", EARLY)
        query.processAllAvailable()
        self.assertEqual(self.spark.table("us17_append").count(), 0)

        # Max 08:30 -> watermark 08:20: both early windows close.
        write_jsonl(source / "02.jsonl", LATER)
        query.processAllAvailable()
        # Watermark moves at the end of a batch; one more
        # (empty) batch emits the closed windows.
        query.processAllAvailable()

        self.assertEqual(
            as_dict(self.spark.table("us17_append").collect()),
            {
                (at("08:00"), "Rabat", "COMPLETED"): (2, Decimal("150.00")),
                (at("08:00"), "Fes", "REJECTED"): (1, Decimal("20.00")),
                (at("08:05"), "Rabat", "COMPLETED"): (1, Decimal("30.00")),
            },
        )
        self.assertEqual(
            query.lastProgress["eventTime"]["watermark"],
            "2026-11-07T08:20:00.000Z",
        )

    def test_missing_event_time_rejected(self):
        with self.assertRaises(ValueError):
            aggregate_with_watermark(
                self.static_events(EARLY).drop("event_time")
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
