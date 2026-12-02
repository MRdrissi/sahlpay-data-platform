"""US-13 / ST-13-01 : protocole de benchmark commun aux approches RDD, DataFrame et Spark SQL.

Règles appliquées à chaque approche mesurée :

1. Même jeu de données : l'historique Bronze d'US-06 (``BRONZE_PATH``), doublons compris.
2. Mêmes filtres et règles d'agrégation : celles d'US-07, implémentées par chaque approche.
3. Mêmes ressources Spark : ``BENCHMARK_RESOURCES`` sur le cluster standalone, une seule session active.
4. Même politique de cache : les données d'entrée sont mises en cache et matérialisées avant toute
   mesure (``cache_and_count``), puis ``WARMUP_RUNS`` exécution(s) d'échauffement non mesurée(s).
5. Actions matérialisées : la fonction mesurée doit renvoyer le résultat d'une action Spark
   (``collect``, ``takeOrdered``...). Un DataFrame ou un RDD non évalué est refusé.
6. Répétitions : ``REPETITIONS`` mesures avec ``time.perf_counter`` ; la statistique retenue est la médiane.
"""

import argparse
import os
import statistics
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable

from pyspark import RDD
from pyspark.sql import DataFrame, SparkSession


BRONZE_PATH = "s3a://lake/bronze/history/transactions_history.jsonl"
WARMUP_RUNS = 1
REPETITIONS = 5
BENCHMARK_RESOURCES = {
    "spark.master": "spark://spark-master:7077",
    "spark.executor.cores": "2",
    "spark.executor.memory": "1g",
    "spark.cores.max": "4",
}


@dataclass(frozen=True)
class BenchmarkResult:
    """Mesures d'une approche : temps de chaque répétition et résultat de la dernière."""

    name: str
    timings: tuple[float, ...]
    result: Any

    @property
    def median(self) -> float:
        return statistics.median(self.timings)

    @property
    def minimum(self) -> float:
        return min(self.timings)

    @property
    def maximum(self) -> float:
        return max(self.timings)


def materialize(value: Any) -> Any:
    """Refuser un objet Spark paresseux : seule une action exécute réellement le calcul."""
    if isinstance(value, (DataFrame, RDD)):
        raise TypeError(
            "La fonction mesurée renvoie un DataFrame ou un RDD non évalué : "
            "terminer par une action (collect, takeOrdered...)."
        )
    return value


def cache_and_count(data: DataFrame | RDD) -> int:
    """Mettre l'entrée en cache et la matérialiser avant les mesures (règle 4)."""
    data.cache()
    return data.count()


def check_resources(spark: SparkSession) -> dict[str, str]:
    """Vérifier que la session utilise les ressources communes du protocole (règle 3)."""
    conf = spark.sparkContext.getConf()
    actual = {key: conf.get(key, "non défini") for key in BENCHMARK_RESOURCES}
    differences = {
        key: (value, BENCHMARK_RESOURCES[key])
        for key, value in actual.items()
        if value != BENCHMARK_RESOURCES[key]
    }
    if differences:
        details = ", ".join(f"{key}={got} (attendu {want})" for key, (got, want) in differences.items())
        raise ValueError(f"Ressources différentes du protocole : {details}")
    return actual


def run_benchmark(
    name: str,
    action: Callable[[], Any],
    warmup: int = WARMUP_RUNS,
    repetitions: int = REPETITIONS,
    clock: Callable[[], float] = time.perf_counter,
) -> BenchmarkResult:
    """Exécuter l'échauffement non mesuré puis chronométrer chaque répétition (règles 4 à 6)."""
    if warmup < 0:
        raise ValueError("Le nombre d'échauffements doit être positif ou nul.")
    if repetitions < 1:
        raise ValueError("Il faut au moins une répétition mesurée.")

    for _ in range(warmup):
        materialize(action())

    timings = []
    result = None
    for _ in range(repetitions):
        start = clock()
        result = materialize(action())
        timings.append(clock() - start)
    return BenchmarkResult(name, tuple(timings), result)


def assert_same_results(results: list[BenchmarkResult], normalize: Callable[[Any], Any] = sorted) -> None:
    """Vérifier que toutes les approches produisent le même résultat, ordre des lignes ignoré."""
    if not results:
        return
    reference = normalize(results[0].result)
    for other in results[1:]:
        if normalize(other.result) != reference:
            raise AssertionError(f"Résultat différent entre {results[0].name} et {other.name}.")


def format_results(results: list[BenchmarkResult]) -> str:
    """Tableau des mesures, trié par médiane croissante."""
    lines = [
        f"{'Approche':<24} | {'Médiane (s)':>11} | {'Min (s)':>8} | {'Max (s)':>8} | {'Mesures':>7}",
        "-" * 70,
    ]
    for item in sorted(results, key=lambda result: result.median):
        lines.append(
            f"{item.name:<24} | {item.median:>11.3f} | {item.minimum:>8.3f}"
            f" | {item.maximum:>8.3f} | {len(item.timings):>7}"
        )
    return "\n".join(lines)


def main() -> None:
    """Démonstration du protocole sur l'agrégation par ville d'US-07 (RDD)."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repetitions", type=int, default=REPETITIONS)
    parser.add_argument("--warmup", type=int, default=WARMUP_RUNS)
    args = parser.parse_args()

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from us07_rdd import decode_transaction, summarize_by_city

    builder = SparkSession.builder.appName("SahlPay-US13-Benchmark-Protocol")
    for key, value in BENCHMARK_RESOURCES.items():
        builder = builder.config(key, value)
    spark = (
        builder.config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        print("Ressources :", check_resources(spark))

        transactions = spark.sparkContext.textFile(BRONZE_PATH).map(decode_transaction)
        print(f"Source : {BRONZE_PATH}")
        print(f"Événements mis en cache : {cache_and_count(transactions)}")

        result = run_benchmark(
            "RDD - montants par ville",
            lambda: summarize_by_city(transactions).collect(),
            warmup=args.warmup,
            repetitions=args.repetitions,
        )
        print(f"Échauffement : {args.warmup} | Répétitions : {args.repetitions}")
        print("Temps mesurés (s) :", ", ".join(f"{value:.3f}" for value in result.timings))
        print(format_results([result]))
        print(f"Villes obtenues : {len(result.result)}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
