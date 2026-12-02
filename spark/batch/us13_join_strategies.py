"""US-13 / ST-13-03 : comparer BroadcastHashJoin et SortMergeJoin sur la jointure transactions-commerçants.

La jointure relie ``transactions.payee_id`` à ``merchants.merchant_id`` (paiements P2M).
Trois stratégies sont comparées sur les mêmes DataFrames :

- ``auto``       : aucun indice, Spark choisit seul (référentiel < spark.sql.autoBroadcastJoinThreshold) ;
- ``broadcast``  : indice BROADCAST, le référentiel est copié sur chaque executor, sans shuffle ;
- ``sort_merge`` : indice MERGE, les deux côtés sont redistribués par clé puis triés.

L'exécution adaptative (AQE) est désactivée pendant l'expérience : sinon Spark peut remplacer
une SortMergeJoin par une BroadcastHashJoin à l'exécution, et le plan observé ne serait pas celui demandé.
"""

import os
import re
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


STRATEGIES = ("auto", "broadcast", "sort_merge")
EXPERIMENT_CONF = {"spark.sql.adaptive.enabled": "false"}
JOIN_OPERATORS = ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")
SHUFFLE_PATTERN = re.compile(r"(?<!Broadcast)Exchange (hashpartitioning|rangepartitioning|SinglePartition|RoundRobinPartitioning)")


def join_transactions_merchants(transactions: DataFrame, merchants: DataFrame, strategy: str) -> DataFrame:
    """Jointure interne transactions-commerçants avec la stratégie demandée."""
    if strategy not in STRATEGIES:
        raise ValueError(f"Stratégie inconnue : {strategy}. Choix : {', '.join(STRATEGIES)}.")

    reference = merchants.select(
        "merchant_id",
        F.col("city").alias("merchant_city"),
        "category",
    )
    if strategy == "broadcast":
        reference = F.broadcast(reference)
    elif strategy == "sort_merge":
        reference = reference.hint("merge")

    joined = transactions.join(reference, transactions.payee_id == reference.merchant_id, "inner")
    return joined.select(
        "tx_id", "type", "status", "city", "amount_mad", "payee_id", "merchant_city", "category"
    )


def physical_plan(df: DataFrame) -> str:
    """Plan physique choisi par Spark (équivalent de la partie « Physical Plan » d'explain)."""
    return df._jdf.queryExecution().executedPlan().toString()


def join_operator(plan: str) -> str:
    """Opérateur de jointure présent dans le plan physique."""
    for operator in JOIN_OPERATORS:
        if operator in plan:
            return operator
    raise ValueError("Aucun opérateur de jointure dans le plan.")


def shuffle_count(plan: str) -> int:
    """Nombre d'échanges de type shuffle (les BroadcastExchange ne sont pas des shuffles)."""
    return len(SHUFFLE_PATTERN.findall(plan))


def same_rows(left: DataFrame, right: DataFrame) -> bool:
    """Égalité des deux résultats en tenant compte des doublons, sans les rapatrier sur le Driver."""
    return left.count() == right.count() and left.exceptAll(right).isEmpty() and right.exceptAll(left).isEmpty()


def main() -> None:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from dataframe_loader import load_merchants, load_transactions
    from us13_benchmark import BENCHMARK_RESOURCES, cache_and_count, format_results, run_benchmark

    builder = SparkSession.builder.appName("SahlPay-US13-Join-Strategies")
    for key, value in {**BENCHMARK_RESOURCES, **EXPERIMENT_CONF}.items():
        builder = builder.config(key, value)
    spark = (
        builder.config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        transactions = load_transactions(spark)
        merchants = load_merchants(spark)
        print(f"Transactions : {cache_and_count(transactions)} | Commerçants : {cache_and_count(merchants)}")
        print("spark.sql.autoBroadcastJoinThreshold :", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
        print("spark.sql.adaptive.enabled :", spark.conf.get("spark.sql.adaptive.enabled"))

        joins = {strategy: join_transactions_merchants(transactions, merchants, strategy) for strategy in STRATEGIES}

        print("\n=== Stratégies observées ===")
        print(f"{'Stratégie':<11} | {'Opérateur':<17} | {'Shuffles':>8} | {'Lignes':>7}")
        for strategy, df in joins.items():
            plan = physical_plan(df)
            print(f"{strategy:<11} | {join_operator(plan):<17} | {shuffle_count(plan):>8} | {df.count():>7}")

        print("\nRésultats identiques (broadcast = sort_merge) :", same_rows(joins["broadcast"], joins["sort_merge"]))
        print("Résultats identiques (auto = broadcast)       :", same_rows(joins["auto"], joins["broadcast"]))

        print("\n=== Durée de la jointure (protocole ST-13-01, action count) ===")
        results = [
            run_benchmark(f"jointure {strategy}", df.count)
            for strategy, df in joins.items()
            if strategy != "auto"
        ]
        print(format_results(results))

        for strategy in ("broadcast", "sort_merge"):
            print(f"\n=== Plan physique : {strategy} ===")
            joins[strategy].explain()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
