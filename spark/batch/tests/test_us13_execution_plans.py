"""ST-13-02 : vérifier l'extraction des plans et la détection des optimisations Catalyst."""

import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from us13_execution_plans import PLAN_STAGES, build_queries, catalyst_observations, explain_text, plan_sections


FIXTURES = Path(__file__).parent / "fixtures" / "dataframes"


class TestPlansExecution(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.appName("SahlPay-US13-ST02")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.queries = build_queries(
            cls.spark, str(FIXTURES / "transactions.jsonl"), str(FIXTURES / "merchants.json")
        )
        cls.observations = {name: catalyst_observations(df) for name, df in cls.queries.items()}

    def test_quatre_plans(self):
        """Parsed non résolu ('city), Analyzed typé (city#), Optimized et Physical présents."""
        plans = plan_sections(self.queries["01-agregation-par-ville"])
        self.assertEqual(tuple(plans), PLAN_STAGES)
        self.assertIn("'city", plans["parsed"])
        self.assertNotIn("'city", plans["analyzed"])
        self.assertRegex(plans["analyzed"], r"city#\d+")
        self.assertIn("HashAggregate", plans["physical"])

    def test_texte_explain_complet(self):
        """Le texte enregistré contient les quatre sections d'explain(True)."""
        text = explain_text(self.queries["03-top-cinq-commercants"])
        for title in ("Parsed Logical Plan", "Analyzed Logical Plan", "Optimized Logical Plan", "Physical Plan"):
            self.assertIn(f"== {title} ==", text)

    def test_agregation_simple(self):
        """Agrégation par ville : deux colonnes lues, agrégation en deux phases, aucun filtre."""
        seen = self.observations["01-agregation-par-ville"]
        self.assertTrue(seen["colonnes_elaguees"])
        self.assertTrue(seen["agregation_partielle"])
        self.assertFalse(seen["filtres_fusionnes"])
        self.assertFalse(seen["filtres_pousses_a_la_source"])

    def test_filtres_marrakech(self):
        """Trois filter() fusionnés, isnotnull ajouté et filtres transmis au scan JSON."""
        seen = self.observations["02-agregation-filtree-marrakech"]
        self.assertTrue(seen["filtres_fusionnes"])
        self.assertTrue(seen["isnotnull_infere"])
        self.assertTrue(seen["filtres_pousses_a_la_source"])

    def test_top_cinq(self):
        """orderBy + limit(5) deviennent un TakeOrderedAndProject, sans tri global."""
        seen = self.observations["03-top-cinq-commercants"]
        self.assertTrue(seen["tri_limite_combines"])
        self.assertTrue(seen["filtres_fusionnes"])

    def test_jointure(self):
        """LEFT JOIN + filtre isNotNull devient INNER JOIN, le filtre status passe avant la jointure."""
        seen = self.observations["04-jointure-revenus-par-categorie"]
        self.assertTrue(seen["jointure_externe_eliminee"])
        self.assertTrue(seen["filtre_avant_jointure"])
        self.assertTrue(seen["jointure_broadcast"])
        self.assertTrue(seen["isnotnull_infere"])
        self.assertFalse(self.observations["01-agregation-par-ville"]["jointure_broadcast"])

    def test_resultats_inchanges(self):
        """Mêmes résultats que les tests US-10 de Mouad : l'optimisation ne change pas le résultat."""
        top = [row.payee_id for row in self.queries["03-top-cinq-commercants"].collect()]
        self.assertEqual(top, ["M-002", "M-999", "M-003", "M-001"])
        revenue = {
            row.merchant_category: row.event_count
            for row in self.queries["04-jointure-revenus-par-categorie"].collect()
        }
        self.assertEqual(revenue, {"epicerie": 4, "carburant": 2})


if __name__ == "__main__":
    unittest.main(verbosity=2)
