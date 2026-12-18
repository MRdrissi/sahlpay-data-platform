"""ST-19-01: Tests of the Silver streaming contract and fixtures.

Run in local[2], without Kafka or MinIO. Written with unittest,
like the rest of the project; pytest can also collect them.
"""

import unittest

from collections import Counter
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    load_merchants,
    load_transactions,
)
from spark.batch.us11_amount_band import add_amount_band_native
from spark.batch.us12_cleaning import (
    DEDUPLICATION_KEY,
    filter_business_values,
    filter_required_fields,
)
from spark.streaming.silver_contract import (
    DEDUP_KEY,
    DEDUP_WATERMARK,
    PARTITION_COLUMNS,
    SILVER_CHECKPOINT_PATH,
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)


TESTS_DIR = Path(__file__).resolve().parent
FIXTURES_DIR = TESTS_DIR / "fixtures" / "silver"
TRANSACTIONS_DIR = FIXTURES_DIR / "transactions"
MERCHANTS_FILE = (
    TESTS_DIR.parents[1]
    / "batch" / "tests" / "fixtures" / "dataframes" / "merchants.json"
)

# Expected results, documented in fixtures/silver/README.md.
EXPECTED_STEP_ROWS = {
    "01-initial.jsonl": 10,
    "02-duplicate-and-late.jsonl": 3,
    "03-after-watermark.jsonl": 2,
}
EXPECTED_RAW_ROWS = 15
EXPECTED_MISSING_REQUIRED = {"TX-0000000105", "TX-0000000109"}
EXPECTED_INVALID_BUSINESS = {
    "TX-0000000106",
    "TX-0000000107",
    "TX-0000000108",
}
EXPECTED_DUPLICATES = {
    ("TX-0000000101", "COMPLETED"): 2,
    ("TX-0000000104", "AUTHORIZED"): 2,
}
EXPECTED_SILVER_ROWS = 8
EXPECTED_KNOWN_MERCHANT_P2M = 5
EXPECTED_UNKNOWN_MERCHANT_P2M = 1
EXPECTED_P2P = 2
EXPECTED_AMOUNT_BANDS = {"micro": 2, "standard": 5, "eleve": 1}
EXPECTED_EVENT_DATES = {date(2026, 11, 7): 5, date(2026, 11, 8): 3}

ENRICHMENT = [
    ("merchant_name", StringType()),
    ("merchant_category", StringType()),
    ("amount_band", StringType()),
    ("event_date", DateType()),
]


class TestSilverContract(unittest.TestCase):
    """Schema, paths and constants. No Spark job is run."""

    def test_schema_starts_with_transaction_contract(self):
        n = len(TRANSACTION_SCHEMA.fields)
        self.assertEqual(
            SILVER_CLEAN_SCHEMA.fields[:n], TRANSACTION_SCHEMA.fields
        )

    def test_enrichment_columns(self):
        n = len(TRANSACTION_SCHEMA.fields)
        added = [
            (f.name, f.dataType) for f in SILVER_CLEAN_SCHEMA.fields[n:]
        ]
        self.assertEqual(added, ENRICHMENT)
        self.assertEqual(len(SILVER_CLEAN_SCHEMA.fields), 14)

    def test_all_fields_nullable(self):
        # P2P transactions keep merchant columns null.
        self.assertTrue(all(f.nullable for f in SILVER_CLEAN_SCHEMA))

    def test_field_names_unique(self):
        names = SILVER_CLEAN_SCHEMA.fieldNames()
        self.assertEqual(len(names), len(set(names)))

    def test_partition_columns_belong_to_schema(self):
        self.assertEqual(PARTITION_COLUMNS, ("city", "event_date"))
        for column in PARTITION_COLUMNS:
            self.assertIn(column, SILVER_CLEAN_SCHEMA.fieldNames())

    def test_paths_are_distinct_s3a_directories(self):
        for path in (SILVER_CLEAN_PATH, SILVER_CHECKPOINT_PATH):
            self.assertTrue(path.startswith("s3a://lake/"))
            self.assertTrue(path.endswith("/"))
        self.assertEqual(
            SILVER_CLEAN_PATH, "s3a://lake/silver/transactions_clean/"
        )
        self.assertFalse(
            SILVER_CHECKPOINT_PATH.startswith(SILVER_CLEAN_PATH)
        )
        self.assertFalse(
            SILVER_CLEAN_PATH.startswith(SILVER_CHECKPOINT_PATH)
        )

    def test_dedup_settings(self):
        self.assertEqual(DEDUP_WATERMARK, "15 minutes")
        self.assertIs(DEDUP_KEY, DEDUPLICATION_KEY)
        self.assertEqual(DEDUP_KEY, ("tx_id", "status"))


class TestSilverFixtures(unittest.TestCase):
    """Fixtures load with the shared loaders and match the README."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-Silver-Contract-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.raw = load_transactions(
            cls.spark, str(TRANSACTIONS_DIR)
        ).cache()
        cls.merchants = load_merchants(cls.spark, str(MERCHANTS_FILE))
        cls.valid = filter_business_values(
            filter_required_fields(cls.raw)
        ).cache()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_step_files(self):
        files = sorted(p.name for p in TRANSACTIONS_DIR.glob("*.jsonl"))
        self.assertEqual(files, sorted(EXPECTED_STEP_ROWS))
        for name, expected in EXPECTED_STEP_ROWS.items():
            df = load_transactions(
                self.spark, str(TRANSACTIONS_DIR / name)
            )
            self.assertEqual(df.count(), expected, name)

    def test_raw_rows_follow_transaction_schema(self):
        self.assertEqual(self.raw.schema, TRANSACTION_SCHEMA)
        self.assertEqual(self.raw.count(), EXPECTED_RAW_ROWS)

    def test_invalid_records(self):
        required = filter_required_fields(self.raw)
        missing = {
            r.tx_id for r in self.raw.subtract(required).collect()
        }
        business = {
            r.tx_id for r in required.subtract(self.valid).collect()
        }
        self.assertEqual(missing, EXPECTED_MISSING_REQUIRED)
        self.assertEqual(business, EXPECTED_INVALID_BUSINESS)

    def test_duplicates(self):
        counts = Counter(
            (r.tx_id, r.status)
            for r in self.valid.select(*DEDUP_KEY).collect()
        )
        duplicates = {k: v for k, v in counts.items() if v > 1}
        self.assertEqual(duplicates, EXPECTED_DUPLICATES)
        self.assertEqual(len(counts), EXPECTED_SILVER_ROWS)

    def test_merchant_coverage(self):
        unique = self.valid.dropDuplicates(list(DEDUP_KEY))
        merchant_ids = self.merchants.select(
            F.col("merchant_id").alias("payee_id")
        )
        p2m = unique.filter(F.col("type") == "P2M")
        known = p2m.join(merchant_ids, "payee_id", "left_semi").count()
        self.assertEqual(known, EXPECTED_KNOWN_MERCHANT_P2M)
        self.assertEqual(
            p2m.count() - known, EXPECTED_UNKNOWN_MERCHANT_P2M
        )
        self.assertEqual(
            unique.filter(F.col("type") == "P2P").count(), EXPECTED_P2P
        )

    def test_amount_bands(self):
        unique = add_amount_band_native(
            self.valid.dropDuplicates(list(DEDUP_KEY))
        )
        rows = unique.groupBy("amount_band").count().collect()
        self.assertEqual(
            {r.amount_band: r["count"] for r in rows},
            EXPECTED_AMOUNT_BANDS,
        )

    def test_event_dates(self):
        unique = self.valid.dropDuplicates(list(DEDUP_KEY))
        rows = (
            unique.groupBy(F.to_date("event_time").alias("d"))
            .count()
            .collect()
        )
        self.assertEqual(
            {r.d: r["count"] for r in rows}, EXPECTED_EVENT_DATES
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
