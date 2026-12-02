"""ST-13-03 : vérifier les stratégies de jointure sur les fixtures DataFrames."""

import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from dataframe_loader import load_merchants, load_transactions
from us13_join_strategies import (
    EXPERIMENT_CONF,
    join_operator,
    join_transactions_merchants,
    physical_plan,
    same_rows,
    shuffle_count,
)


FIXTURES = Path(__file__).parent / "fixtures" / "dataframes"


class TestStrategiesJointure(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        builder = SparkSession.builder.appName("SahlPay-US13-ST03").config("spark.sql.shuffle.partitions", "4")
        for key, value in EXPERIMENT_CONF.items():
            builder = builder.config(key, value)
        cls.spark = builder.getOrCreate()
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.transactions = load_transactions(cls.spark, str(FIXTURES / "transactions.jsonl"))
        cls.merchants = load_merchants(cls.spark, str(FIXTURES / "merchants.json"))

    def join(self, strategy):
        return join_transactions_merchants(self.transactions, self.merchants, strategy)

    def test_broadcast_sans_shuffle(self):
        """L'indice BROADCAST produit une BroadcastHashJoin sans aucun shuffle."""
        plan = physical_plan(self.join("broadcast"))
        self.assertEqual(join_operator(plan), "BroadcastHashJoin")
        self.assertIn("BroadcastExchange", plan)
        self.assertEqual(shuffle_count(plan), 0)

    def test_sort_merge_avec_shuffles(self):
        """L'indice MERGE produit une SortMergeJoin : un shuffle et un tri de chaque côté."""
        plan = physical_plan(self.join("sort_merge"))
        self.assertEqual(join_operator(plan), "SortMergeJoin")
        self.assertEqual(shuffle_count(plan), 2)
        self.assertEqual(plan.count("Sort ["), 2)

    def test_auto_choisit_broadcast(self):
        """Sans indice, le petit référentiel passe sous le seuil de broadcast automatique."""
        self.assertEqual(join_operator(physical_plan(self.join("auto"))), "BroadcastHashJoin")

    def test_resultats_identiques(self):
        """10 lignes : le marchand inconnu M-999 et le transfert P2P sont exclus, les doublons gardés."""
        broadcast = self.join("broadcast")
        sort_merge = self.join("sort_merge")
        self.assertEqual(broadcast.count(), 10)
        self.assertTrue(same_rows(broadcast, sort_merge))
        ids = [row.tx_id for row in broadcast.collect()]
        self.assertEqual(ids.count("TX-0000000001"), 3)
        self.assertNotIn("TX-0000000006", ids)
        self.assertNotIn("TX-0000000007", ids)

    def test_difference_detectee(self):
        """same_rows signale une ligne manquante."""
        broadcast = self.join("broadcast")
        self.assertFalse(same_rows(broadcast, broadcast.limit(9)))

    def test_strategie_inconnue(self):
        with self.assertRaises(ValueError):
            self.join("hash")


if __name__ == "__main__":
    unittest.main(verbosity=2)
