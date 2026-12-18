"""ST-19-03: Tests of the merchant enrichment for Silver streaming.

Input: the fixtures cleaned by validate_and_deduplicate (8 rows).
Static mode checks values, schema and physical plan; streaming mode
plays the three fixture files as three micro-batches.
Run in local[2], without Kafka or MinIO.
"""

import os
import shutil
import tempfile
import time
import unittest

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import (
    TIMESTAMP_FORMAT,
    TIMEZONE,
    TRANSACTION_SCHEMA,
    load_merchants,
    load_transactions,
)
from spark.batch.us13_join_strategies import join_operator, physical_plan
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.silver_dedup import validate_and_deduplicate
from spark.streaming.silver_enrichment import enrich_transactions


TESTS_DIR = Path(__file__).resolve().parent
TRANSACTIONS_DIR = TESTS_DIR / "fixtures" / "silver" / "transactions"
MERCHANTS_FILE = (
    TESTS_DIR.parents[1]
    / "batch" / "tests" / "fixtures" / "dataframes" / "merchants.json"
)

D1, D2 = date(2026, 11, 7), date(2026, 11, 8)

# (tx_id, status) -> (merchant_name, merchant_category, amount_band, event_date)
EXPECTED = {
    ("TX-0000000101", "COMPLETED"): ("Merchant 001", "epicerie", "micro", D1),
    ("TX-0000000102", "COMPLETED"): (None, None, "standard", D1),
    ("TX-0000000103", "COMPLETED"): (None, None, "eleve", D1),
    ("TX-0000000104", "AUTHORIZED"): ("Merchant 002", "carburant", "standard", D1),
    ("TX-0000000104", "COMPLETED"): ("Merchant 002", "carburant", "standard", D1),
    ("TX-0000000110", "COMPLETED"): ("Merchant 003", "epicerie", "standard", D2),
    ("TX-0000000111", "COMPLETED"): ("Merchant 001", "epicerie", "standard", D2),
    ("TX-0000000112", "INITIATED"): (None, None, "micro", D2),
}
EXPECTED_ROWS_PER_BATCH = {0: 5, 1: 2, 2: 1}


def as_dict(rows):
    return {
        (r.tx_id, r.status): (
            r.merchant_name, r.merchant_category, r.amount_band, r.event_date
        )
        for r in rows
    }


def build_spark():
    spark = (
        SparkSession.builder
        .appName("SahlPay-Silver-Enrichment-Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class TestSilverEnrichmentStatic(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_spark()
        cls.addClassCleanup(cls.spark.stop)

        cls.merchants = load_merchants(cls.spark, str(MERCHANTS_FILE))
        cls.cleaned = validate_and_deduplicate(
            load_transactions(cls.spark, str(TRANSACTIONS_DIR))
        )
        cls.result = enrich_transactions(cls.cleaned, cls.merchants)
        cls.rows = cls.result.collect()

    def test_reference_has_unique_merchant_ids(self):
        ids = [r.merchant_id for r in self.merchants.collect()]
        self.assertNotIn(None, ids)
        self.assertEqual(len(ids), len(set(ids)))

    def test_enriched_values(self):
        self.assertEqual(as_dict(self.rows), EXPECTED)

    def test_row_count_preserved(self):
        self.assertEqual(len(self.rows), self.cleaned.count())

    def test_p2p_and_unknown_merchant_kept_with_nulls(self):
        unmatched = [
            r for r in self.rows
            if r.type == "P2P" or r.payee_id == "M-999"
        ]
        self.assertEqual(len(unmatched), 3)
        for r in unmatched:
            self.assertIsNone(r.merchant_name)
            self.assertIsNone(r.merchant_category)

    def test_schema_is_silver_contract(self):
        # Names, types, order and nullability.
        self.assertEqual(self.result.schema, SILVER_CLEAN_SCHEMA)

    def test_physical_plan_uses_broadcast_hash_join(self):
        self.assertEqual(
            join_operator(physical_plan(self.result)), "BroadcastHashJoin"
        )

    def test_non_utc_session_rejected(self):
        self.spark.conf.set("spark.sql.session.timeZone", "Africa/Casablanca")
        self.addCleanup(
            self.spark.conf.set, "spark.sql.session.timeZone", "UTC"
        )
        with self.assertRaisesRegex(ValueError, "time zone"):
            enrich_transactions(self.cleaned, self.merchants)

    def test_missing_column_rejected(self):
        with self.assertRaisesRegex(ValueError, "payee_id"):
            enrich_transactions(
                self.cleaned.drop("payee_id"), self.merchants
            )


class TestSilverEnrichmentStreaming(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = build_spark()
        cls.addClassCleanup(cls.spark.stop)

        root = Path(tempfile.mkdtemp(prefix="silver-enrichment-"))
        cls.addClassCleanup(shutil.rmtree, root, True)
        source = root / "source"
        source.mkdir()

        # The file source orders files by modification time.
        base = time.time() - 60
        for index, path in enumerate(sorted(TRANSACTIONS_DIR.glob("*.jsonl"))):
            target = source / path.name
            shutil.copyfile(path, target)
            os.utime(target, (base + index, base + index))

        stream = (
            cls.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("timestampFormat", TIMESTAMP_FORMAT)
            .option("timeZone", TIMEZONE)
            .option("mode", "FAILFAST")
            .option("maxFilesPerTrigger", 1)
            .json(str(source))
        )
        merchants = load_merchants(cls.spark, str(MERCHANTS_FILE))
        cls.result = enrich_transactions(
            validate_and_deduplicate(stream), merchants
        )

        cls.batches = {}

        def capture(batch_df, batch_id):
            cls.batches[int(batch_id)] = batch_df.collect()

        query = (
            cls.result.writeStream
            .outputMode("append")
            .foreachBatch(capture)
            .option("checkpointLocation", str(root / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        if not query.awaitTermination(180):
            query.stop()
            raise TimeoutError("Silver enrichment query did not terminate.")

    def test_result_is_streaming(self):
        self.assertTrue(self.result.isStreaming)

    def test_rows_per_micro_batch(self):
        counts = {b: len(r) for b, r in self.batches.items() if r}
        self.assertEqual(counts, EXPECTED_ROWS_PER_BATCH)

    def test_enriched_values(self):
        rows = [r for batch in self.batches.values() for r in batch]
        self.assertEqual(len(rows), len(EXPECTED))
        self.assertEqual(as_dict(rows), EXPECTED)


if __name__ == "__main__":
    unittest.main(verbosity=2)
