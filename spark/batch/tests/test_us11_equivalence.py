"""
ST-11-03 : équivalence UDF Python / fonctions natives Spark.

- Valeurs limites et NULL
- Historique Bronze complet (50 000 événements)
- Aucune déduplication
"""

import os
import unittest
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from spark.batch.dataframe_loader import load_transactions
from spark.batch.us11_amount_band import (
    add_amount_band_udf,
    add_amount_band_native,
)


class TestAmountBandEquivalence(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SahlPay-ST-11-03")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def compare_implementations(self, df):
        """Calcule les deux classifications sur les mêmes lignes."""

        with_udf = (
            add_amount_band_udf(df)
            .withColumnRenamed(
                "amount_band", "amount_band_udf"
            )
        )

        return (
            add_amount_band_native(with_udf)
            .withColumnRenamed(
                "amount_band", "amount_band_native"
            )
        )

    def test_reference_cases(self):
        """Compare les résultats sur les valeurs limites."""

        cases = [
            ("T1", Decimal("0.00"), "micro"),
            ("T2", Decimal("49.99"), "micro"),
            ("T3", Decimal("50.00"), "standard"),
            ("T4", Decimal("1000.00"), "standard"),
            ("T5", Decimal("2000.00"), "standard"),
            ("T6", Decimal("2000.01"), "eleve"),
            ("T7", None, None),
        ]

        schema = StructType([
            StructField("case_id", StringType(), False),
            StructField("amount_mad", DecimalType(18, 2), True),
        ])

        df = self.spark.createDataFrame(
            [(key, amount) for key, amount, _ in cases],
            schema=schema,
        )

        results = self.compare_implementations(df)

        actual = {
            row["case_id"]: row
            for row in results.collect()
        }

        self.assertEqual(len(actual), len(cases))

        for key, _, expected in cases:
            with self.subTest(case=key):
                self.assertEqual(
                    actual[key]["amount_band_udf"], expected
                )
                self.assertEqual(
                    actual[key]["amount_band_native"], expected
                )

    def test_bronze_history_50000(self):
        """Compare les classifications sur les 50 000 événements."""

        raw_path = os.environ.get("SAHLPAY_BRONZE_PATH")

        if not raw_path:
            self.fail(
                "Définir SAHLPAY_BRONZE_PATH vers le fichier "
                "transactions_history.jsonl."
            )

        # Conversion automatique d'un chemin Windows local.
        local_file = Path(raw_path)

        if local_file.is_file():
            path = local_file.resolve().as_uri()
        else:
            path = raw_path

        bronze_df = load_transactions(
            self.spark, path=path
        )

        total = bronze_df.count()

        self.assertEqual(
            total, 50000,
            f"Historique inattendu : {total} événements"
        )

        compared = self.compare_implementations(bronze_df)

        # <=> : égalité null-safe de Spark.
        # Deux valeurs NULL sont considérées équivalentes.
        divergences = compared.filter(
            ~F.col("amount_band_udf").eqNullSafe(
                F.col("amount_band_native")
            )
        ).count()

        self.assertEqual(
            divergences, 0,
            f"{divergences} classifications divergentes"
        )

        self.assertEqual(compared.count(), 50000)


if __name__ == "__main__":
    unittest.main()
