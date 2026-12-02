"""ST-13-01 : vérifier les règles du protocole de benchmark."""

import unittest

from pyspark.sql import SparkSession

from us13_benchmark import (
    BenchmarkResult,
    assert_same_results,
    cache_and_count,
    run_benchmark,
)


class FakeClock:
    """Horloge déterministe : chaque appel avance du pas suivant de la liste."""

    def __init__(self, steps):
        self.now = 0.0
        self.steps = iter(steps)
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.calls % 2 == 0:
            self.now += next(self.steps)
        return self.now


class TestProtocoleBenchmark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("SahlPay-US13-ST01").getOrCreate()
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_echauffement_non_mesure(self):
        """L'échauffement exécute l'action sans produire de mesure."""
        calls = []
        result = run_benchmark("compteur", lambda: calls.append(1) or len(calls), warmup=2, repetitions=3)
        self.assertEqual(len(calls), 5)
        self.assertEqual(len(result.timings), 3)
        self.assertEqual(result.result, 5)

    def test_mediane_resiste_a_une_mesure_isolee(self):
        """La médiane de 1, 2, 3, 4 et 100 secondes vaut 3 secondes."""
        clock = FakeClock([1.0, 100.0, 2.0, 4.0, 3.0])
        result = run_benchmark("horloge", lambda: 0, warmup=0, repetitions=5, clock=clock)
        self.assertEqual(result.timings, (1.0, 100.0, 2.0, 4.0, 3.0))
        self.assertEqual(result.median, 3.0)
        self.assertEqual((result.minimum, result.maximum), (1.0, 100.0))

    def test_objet_paresseux_refuse(self):
        """Un DataFrame ou un RDD non évalué ne peut pas être chronométré."""
        df = self.spark.range(10)
        for lazy in (lambda: df, lambda: df.rdd):
            with self.subTest(lazy=lazy):
                with self.assertRaises(TypeError):
                    run_benchmark("paresseux", lazy, warmup=0, repetitions=1)

    def test_action_materialisee_acceptee(self):
        """Le résultat d'une action est conservé."""
        df = self.spark.range(10)
        result = run_benchmark("collect", lambda: df.count(), warmup=0, repetitions=2)
        self.assertEqual(result.result, 10)

    def test_cache_et_materialisation(self):
        """L'entrée est mise en cache et comptée avant les mesures."""
        df = self.spark.range(25)
        self.assertEqual(cache_and_count(df), 25)
        self.assertTrue(df.is_cached)

    def test_resultats_identiques(self):
        """L'ordre des lignes est ignoré, une valeur différente est signalée."""
        rdd = BenchmarkResult("RDD", (1.0,), [("Fes", 3), ("Rabat", 6)])
        sql = BenchmarkResult("SQL", (1.0,), [("Rabat", 6), ("Fes", 3)])
        wrong = BenchmarkResult("DF", (1.0,), [("Rabat", 5), ("Fes", 3)])
        assert_same_results([rdd, sql])
        with self.assertRaises(AssertionError):
            assert_same_results([rdd, wrong])

    def test_parametres_invalides(self):
        """Au moins une répétition et un échauffement positif ou nul."""
        with self.assertRaises(ValueError):
            run_benchmark("x", lambda: 0, repetitions=0)
        with self.assertRaises(ValueError):
            run_benchmark("x", lambda: 0, warmup=-1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
