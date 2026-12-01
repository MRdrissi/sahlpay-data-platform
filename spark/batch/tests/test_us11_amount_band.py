"""
ST-11-01 : tests de la classification amount_band par UDF.
"""

import unittest
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from spark.batch.us11_amount_band import (
    add_amount_band_udf,
    add_amount_band_native,
)


class TestAmountBandUDF(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-ST-11-01")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_amount_band_boundaries(self):
        """Vérifie les seuils métier."""

        schema = StructType([
            StructField("tx_id", StringType(), False),
            StructField("amount_mad", DecimalType(18, 2), True),
        ])

        transactions = [
            ("TX-001", Decimal("0.00")),
            ("TX-002", Decimal("49.99")),
            ("TX-003", Decimal("50.00")),
            ("TX-004", Decimal("1000.00")),
            ("TX-005", Decimal("2000.00")),
            ("TX-006", Decimal("2000.01")),
        ]

        df = self.spark.createDataFrame(
            transactions, schema=schema
        )

        result = add_amount_band_udf(df)

        actual = {
            row["tx_id"]: row["amount_band"]
            for row in result.collect()
        }

        expected = {
            "TX-001": "micro",
            "TX-002": "micro",
            "TX-003": "standard",
            "TX-004": "standard",
            "TX-005": "standard",
            "TX-006": "eleve",
        }

        self.assertEqual(actual, expected)

    def test_null_amount(self):
        """Un montant NULL reste non classifié."""

        schema = StructType([
            StructField("amount_mad", DecimalType(18, 2), True),
        ])

        df = self.spark.createDataFrame(
            [(None,)], schema=schema
        )

        result = add_amount_band_udf(df)

        self.assertIsNone(
            result.collect()[0]["amount_band"]
        )

    def test_dataframe_enrichment(self):
        """L'enrichissement conserve les données initiales."""

        schema = StructType([
            StructField("tx_id", StringType(), False),
            StructField("amount_mad", DecimalType(18, 2), True),
        ])

        df = self.spark.createDataFrame(
            [("TX-007", Decimal("150.00"))],
            schema=schema,
        )

        result = add_amount_band_udf(df)

        self.assertIn("amount_band", result.columns)
        self.assertNotIn("amount_band", df.columns)

        self.assertIsInstance(
            result.schema["amount_band"].dataType,
            StringType,
        )

        row = result.first()

        self.assertEqual(row["tx_id"], "TX-007")
        self.assertEqual(row["amount_mad"], Decimal("150.00"))
        self.assertEqual(row["amount_band"], "standard")

    def test_native_boundaries_and_equivalence(self):
        """Valide les seuils, NULL et l'équivalence avec la UDF."""

        amounts = [
            Decimal("0.00"),
            Decimal("49.99"),
            Decimal("50.00"),
            Decimal("1000.00"),
            Decimal("2000.00"),
            Decimal("2000.01"),
            None,
        ]

        schema = StructType([
            StructField("amount_mad", DecimalType(18, 2), True),
        ])

        df = self.spark.createDataFrame(
            [(amount,) for amount in amounts],
            schema=schema,
        )

        native_df = add_amount_band_native(df)
        udf_df = add_amount_band_udf(df)

        native_result = [
            row["amount_band"]
            for row in native_df.collect()
        ]

        udf_result = [
            row["amount_band"]
            for row in udf_df.collect()
        ]

        expected = [
            "micro",
            "micro",
            "standard",
            "standard",
            "standard",
            "eleve",
            None,
        ]

        # Validation indépendante des règles métier
        self.assertEqual(native_result, expected)

        # Équivalence avec ST-11-01
        self.assertEqual(native_result, udf_result)

        # Conservation des données d'origine
        self.assertEqual(native_df.count(), len(amounts))
        self.assertIn("amount_mad", native_df.columns)
        self.assertIn("amount_band", native_df.columns)
        self.assertNotIn("amount_band", df.columns)


if __name__ == "__main__":
    unittest.main()