"""US-13 / ST-13-04 : comparer les performances RDD, DataFrame et Spark SQL sur les mêmes agrégations.

Les trois implémentations comparées existent déjà et ne sont pas modifiées :

- RDD       : us07_rdd (US-07, Marwane) ;
- DataFrame : dataframe_analytics (US-10 / ST-10-01, Mouad) ;
- Spark SQL : sql_analytics (US-10 / ST-10-02, Mouad).

Deux requêtes métier, à périmètre identique (historique Bronze complet, doublons compris) :

- villes : nombre d'événements, total et moyenne arrondie au centime par ville ;
- top5   : cinq commerçants recevant le plus en paiements P2M COMPLETED.

Le protocole de ST-13-01 s'applique : même source, mêmes ressources, entrées mises en cache et
matérialisées, un échauffement non mesuré, cinq mesures, médiane. Les résultats sont normalisés
(types Python identiques) puis comparés avant toute conclusion sur les temps.
"""

import os
import sys
from decimal import Decimal
from typing import Any, Callable

from pyspark import RDD
from pyspark.sql import DataFrame, SparkSession


QUERIES = ("villes", "top5")
APIS = ("RDD", "DataFrame", "Spark SQL")
VIEW_NAME = "us13_transactions"


def normalize_cities(rows: list) -> dict[str, tuple[int, Decimal, Decimal]]:
    """Ville -> (événements, total, moyenne), pour des tuples RDD ou des Row DataFrame/SQL."""
    result = {}
    for row in rows:
        if isinstance(row, tuple) and len(row) == 2 and isinstance(row[1], tuple):
            city, (count, total, average) = row
        else:
            city, count, total, average = row["city"], row["event_count"], row["total_mad"], row["average_mad"]
        result[city] = (int(count), Decimal(total), Decimal(average))
    return result


def normalize_top5(rows: list) -> list[tuple[str, Decimal]]:
    """Classement ordonné (commerçant, total), pour des tuples RDD ou des Row DataFrame/SQL."""
    return [
        (row[0], Decimal(row[1])) if isinstance(row, tuple) else (row["payee_id"], Decimal(row["total_mad"]))
        for row in rows
    ]


NORMALIZERS = {"villes": normalize_cities, "top5": normalize_top5}


def build_actions(
    spark: SparkSession, transactions_rdd: RDD, transactions_df: DataFrame
) -> dict[str, dict[str, Callable[[], Any]]]:
    """Pour chaque requête, l'action à chronométrer dans chaque API (toutes terminent par une action)."""
    import dataframe_analytics as df_api
    import sql_analytics as sql_api
    import us07_rdd as rdd_api

    sql_api.register_transactions_view(transactions_df, VIEW_NAME)
    return {
        "villes": {
            "RDD": lambda: rdd_api.summarize_by_city(transactions_rdd).collect(),
            "DataFrame": lambda: df_api.summarize_by_city(transactions_df).collect(),
            "Spark SQL": lambda: sql_api.summarize_by_city(spark, VIEW_NAME).collect(),
        },
        "top5": {
            "RDD": lambda: rdd_api.top_five_merchants(transactions_rdd),
            "DataFrame": lambda: df_api.top_five_merchants(transactions_df).collect(),
            "Spark SQL": lambda: sql_api.top_five_merchants(spark, VIEW_NAME).collect(),
        },
    }


def compare_apis(
    spark: SparkSession,
    transactions_rdd: RDD,
    transactions_df: DataFrame,
    warmup: int | None = None,
    repetitions: int | None = None,
) -> dict[str, list]:
    """Mesurer chaque API selon le protocole, puis vérifier l'égalité des résultats normalisés."""
    from us13_benchmark import REPETITIONS, WARMUP_RUNS, assert_same_results, run_benchmark

    warmup = WARMUP_RUNS if warmup is None else warmup
    repetitions = REPETITIONS if repetitions is None else repetitions
    actions = build_actions(spark, transactions_rdd, transactions_df)

    measures = {}
    for query in QUERIES:
        results = [
            run_benchmark(f"{api} - {query}", actions[query][api], warmup=warmup, repetitions=repetitions)
            for api in APIS
        ]
        assert_same_results(results, normalize=NORMALIZERS[query])
        measures[query] = results
    return measures


def ratio_table(results: list) -> str:
    """Médianes et rapport à l'API RDD, pour une requête."""
    reference = next(item.median for item in results if item.name.startswith("RDD"))
    lines = [f"{'API':<12} | {'Médiane (s)':>11} | {'Min (s)':>8} | {'Max (s)':>8} | {'vs RDD':>7}", "-" * 58]
    for item in sorted(results, key=lambda result: result.median):
        api = item.name.split(" - ")[0]
        lines.append(
            f"{api:<12} | {item.median:>11.3f} | {item.minimum:>8.3f} | {item.maximum:>8.3f}"
            f" | {item.median / reference:>6.2f}x"
        )
    return "\n".join(lines)


def main() -> None:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from dataframe_loader import load_transactions
    from us07_rdd import BRONZE_PATH, decode_transaction
    from us13_benchmark import BENCHMARK_RESOURCES, REPETITIONS, WARMUP_RUNS, cache_and_count, check_resources

    builder = SparkSession.builder.appName("SahlPay-US13-API-Comparison")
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
        transactions_rdd = spark.sparkContext.textFile(BRONZE_PATH).map(decode_transaction)
        transactions_df = load_transactions(spark)
        print(f"Source : {BRONZE_PATH}")
        print(f"Mis en cache : RDD {cache_and_count(transactions_rdd)} | DataFrame {cache_and_count(transactions_df)}")
        print(f"Échauffement : {WARMUP_RUNS} | Répétitions : {REPETITIONS}")

        measures = compare_apis(spark, transactions_rdd, transactions_df)
        print("\nRésultats identiques entre RDD, DataFrame et Spark SQL : True (vérifié pour chaque requête)")

        for query in QUERIES:
            print(f"\n=== {query} ===")
            print(ratio_table(measures[query]))

        cities = normalize_cities(measures["villes"][0].result)
        top5 = normalize_top5(measures["top5"][0].result)
        print("\n=== Contrôle du périmètre (référence US-07) ===")
        print(f"Villes : {len(cities)} | Rabat : {cities['Rabat'][0]} événements, moyenne {cities['Rabat'][2]} MAD")
        print("Top 5 : " + ", ".join(f"{merchant} ({total})" for merchant, total in top5))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
