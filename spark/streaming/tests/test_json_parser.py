"""Deterministic tests for the transaction JSON parser."""

import json
import unittest

from datetime import datetime, timezone
from decimal import Decimal

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.streaming.json_parser import parse_transactions


class TestTransactionParser(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US15-Parser-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.event = {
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

    def make_input(self, *events):
        return self.spark.createDataFrame(
            [
                (json.dumps(event).encode("utf-8"),)
                for event in events
            ],
            "value binary",
        )

    def test_transaction_schema(self):
        parsed = parse_transactions(
            self.make_input(self.event)
        )

        self.assertEqual(
            parsed.schema,
            TRANSACTION_SCHEMA,
        )

    def test_transaction_fields(self):
        parsed = parse_transactions(
            self.make_input(self.event)
        )

        row = parsed.collect()[0]

        for field, value in self.event.items():
            if field not in ("amount_mad", "event_time"):
                self.assertEqual(row[field], value)

    def test_decimal_amount(self):
        parsed = parse_transactions(
            self.make_input(self.event)
        )

        row = parsed.collect()[0]

        self.assertIsInstance(
            row.amount_mad,
            Decimal,
        )

        self.assertEqual(
            row.amount_mad,
            Decimal("125.50"),
        )

    def test_utc_timestamp(self):
        parsed = parse_transactions(
            self.make_input(self.event)
        )

        actual = parsed.select(
            F.col("event_time").cast("long")
        ).first()[0]

        expected = int(
            datetime(
                2026, 12, 2, 15, 0, 0,
                tzinfo=timezone.utc,
            ).timestamp()
        )

        self.assertEqual(actual, expected)

    def test_timezone_offset_conversion(self):
        event = {
            **self.event,
            "event_time": "2026-12-02T16:00:00+01:00",
        }

        parsed = parse_transactions(
            self.make_input(event)
        )

        actual = parsed.select(
            F.col("event_time").cast("long")
        ).first()[0]

        expected = int(
            datetime(
                2026, 12, 2, 15, 0, 0,
                tzinfo=timezone.utc,
            ).timestamp()
        )

        self.assertEqual(actual, expected)

    def test_duplicates_are_preserved(self):
        parsed = parse_transactions(
            self.make_input(self.event, self.event)
        )

        rows = parsed.collect()

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0], rows[1])

    def test_late_events_are_preserved(self):
        late_event = {
            **self.event,
            "tx_id": "TX-0000000002",
            "event_time": "2026-12-02T14:45:00Z",
        }

        parsed = parse_transactions(
            self.make_input(self.event, late_event)
        )

        rows = parsed.collect()

        self.assertEqual(len(rows), 2)
        self.assertEqual(
            {row.tx_id for row in rows},
            {"TX-0000000001", "TX-0000000002"},
        )

    def test_invalid_json_fails(self):
        raw = self.spark.createDataFrame(
            [(b'{"tx_id": invalid',)],
            "value binary",
        )

        with self.assertRaises(Py4JJavaError) as error:
            parse_transactions(raw).collect()

        self.assertIn(
            "MALFORMED_RECORD_IN_PARSING",
            str(error.exception),
        )

    def test_missing_field_is_nullable(self):
        event = dict(self.event)
        del event["city"]

        parsed = parse_transactions(
            self.make_input(event)
        )

        self.assertIsNone(
            parsed.collect()[0].city
        )

    def test_streaming_dataframe_is_preserved(self):
        raw = (
            self.spark.readStream
            .format("rate")
            .load()
            .select(
                F.lit(json.dumps(self.event))
                .cast("binary")
                .alias("value")
            )
        )

        parsed = parse_transactions(raw)

        self.assertTrue(parsed.isStreaming)
        self.assertEqual(
            parsed.schema,
            TRANSACTION_SCHEMA,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)