"""ST-29-03: the backend event examples are read by parse_transactions.

The contracts folder is mounted read-only in the Jupyter container
(/home/spark/services/contracts).
"""

import json
import unittest

from collections import Counter
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TIMEZONE, TRANSACTION_SCHEMA
from spark.streaming.json_parser import parse_transactions


CONTRACTS = Path("/home/spark/services/contracts")
EXAMPLES = CONTRACTS / "examples" / "transaction-events.json"
EVENT_SCHEMA = CONTRACTS / "transaction-event.schema.json"


class TestTransactionEventContract(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Event-Contract-Tests")
            .config("spark.sql.session.timeZone", TIMEZONE)
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.events = json.loads(EXAMPLES.read_text(encoding="utf-8"))
        # Same shape as a Kafka source: key = tx_id, value = JSON bytes.
        kafka_like = cls.spark.createDataFrame(
            [
                (e["tx_id"].encode(), json.dumps(e).encode())
                for e in cls.events
            ],
            "key binary, value binary",
        )
        cls.rows = parse_transactions(kafka_like).collect()

    def test_schema_fields_follow_transaction_schema(self):
        schema = json.loads(EVENT_SCHEMA.read_text(encoding="utf-8"))
        self.assertEqual(
            list(schema["properties"]), TRANSACTION_SCHEMA.fieldNames()
        )

    def test_every_example_is_parsed_without_null(self):
        self.assertEqual(len(self.rows), len(self.events))
        for row in self.rows:
            self.assertNotIn(None, row.asDict().values(), row)

    def test_values_are_preserved(self):
        by_key = {(r.tx_id, r.status): r for r in self.rows}
        for event in self.events:
            row = by_key[(event["tx_id"], event["status"])]
            self.assertEqual(
                row.amount_mad,
                Decimal(str(event["amount_mad"])).quantize(Decimal("0.01")),
            )
            self.assertEqual(
                row.event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
                event["event_time"],
            )
            self.assertEqual(row.type, event["type"])

    def test_one_row_per_tx_id_and_status(self):
        keys = Counter((r.tx_id, r.status) for r in self.rows)
        self.assertEqual(max(keys.values()), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
