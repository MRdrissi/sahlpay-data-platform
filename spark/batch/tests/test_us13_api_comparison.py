"""ST-13-04 : vérifier que RDD, DataFrame et Spark SQL donnent les mêmes résultats sur la fixture US-07."""

import unittest
from decimal import Decimal
from pathlib import Path

from pyspark.sql import Row, SparkSession

from dataframe_loader import load_transactions
from us07_rdd import decode_transaction
from us13_api_comparison import APIS, QUERIES, compare_apis, normalize_cities, normalize_top5


REFERENCE = Path(__file__).parent / "fixtures" / "us07_reference.jsonl"


class TestComparaisonApis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.appName("SahlPay-US13-ST04")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        lines = REFERENCE.read_text(encoding="utf-8").splitlines()
        cls.rdd = cls.spark.sparkContext.parallelize(lines, 3).map(decode_transaction).cache()
        cls.df = load_transactions(cls.spark, str(REFERENCE)).cache()
        cls.measures = compare_apis(cls.spark, cls.rdd, cls.df, warmup=0, repetitions=2)

    def test_trois_apis_mesurees(self):
        """Chaque requête est mesurée pour les trois API, avec deux répétitions."""
        self.assertEqual(tuple(self.measures), QUERIES)
        for query in QUERIES:
            names = [result.name.split(" - ")[0] for result in self.measures[query]]
            self.assertEqual(tuple(names), APIS)
            self.assertTrue(all(len(result.timings) == 2 for result in self.measures[query]))

    def test_villes_identiques_et_conformes(self):
        """Les trois API retrouvent les valeurs calculées à la main dans les tests US-07."""
        expected = {
            "Rabat": (6, Decimal("540.21"), Decimal("90.04")),
            "Casablanca": (2, Decimal("120.01"), Decimal("60.01")),
            "Fes": (3, Decimal("280.00"), Decimal("93.33")),
        }
        for result in self.measures["villes"]:
            with self.subTest(api=result.name):
                self.assertEqual(normalize_cities(result.result), expected)

    def test_top5_identique_et_ordonne(self):
        """Même classement et même départage (M-005 devant M-006) dans les trois API."""
        expected = [
            ("M-001", Decimal("80.21")),
            ("M-002", Decimal("70.00")),
            ("M-003", Decimal("60.00")),
            ("M-004", Decimal("50.01")),
            ("M-005", Decimal("40.00")),
        ]
        for result in self.measures["top5"]:
            with self.subTest(api=result.name):
                self.assertEqual(normalize_top5(result.result), expected)

    def test_normalisation_formats(self):
        """Un tuple RDD et une Row SQL représentant la même ville sont normalisés à l'identique."""
        rdd_row = ("Fes", (3, Decimal("280.00"), Decimal("93.33")))
        sql_row = Row(city="Fes", event_count=3, total_mad=Decimal("280.00"), average_mad=Decimal("93.330000"))
        self.assertEqual(normalize_cities([rdd_row]), normalize_cities([sql_row]))
        self.assertEqual(
            normalize_top5([("M-1", Decimal("1.50"))]),
            normalize_top5([Row(payee_id="M-1", total_mad=Decimal("1.5"))]),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
