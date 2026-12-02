"""US-13 / ST-13-02 : analyser explain(True) et les optimisations Catalyst des requêtes US-10.

Pour chaque requête, Spark produit quatre plans :

- Parsed Logical Plan    : la requête telle qu'écrite, colonnes non résolues ('city) ;
- Analyzed Logical Plan  : colonnes et types vérifiés dans le schéma (city#5: string) ;
- Optimized Logical Plan : plan réécrit par les règles de Catalyst ;
- Physical Plan          : opérateurs réellement exécutés (scan, agrégations, jointure, shuffles).

Les requêtes analysées sont celles de US-10 (dataframe_analytics, merchant_analytics), sans les modifier.
Les données ne sont pas mises en cache : un cache masquerait la lecture du fichier (élagage de colonnes,
filtres poussés) derrière un InMemoryTableScan.
"""

import argparse
import os
import re
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


PLAN_STAGES = ("parsed", "analyzed", "optimized", "physical")


def plan_sections(df: DataFrame) -> dict[str, str]:
    """Les quatre plans d'une requête, tels qu'explain(True) les affiche."""
    execution = df._jdf.queryExecution()
    return {
        "parsed": execution.logical().toString(),
        "analyzed": execution.analyzed().toString(),
        "optimized": execution.optimizedPlan().toString(),
        "physical": execution.executedPlan().toString(),
    }


def explain_text(df: DataFrame) -> str:
    """Texte complet d'explain(True), pour l'enregistrer dans un fichier."""
    return df.sparkSession._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), "extended")


def _count(pattern: str, plan: str) -> int:
    return len(re.findall(pattern, plan))


def _read_columns(physical: str) -> list[int]:
    """Nombre de colonnes lues par chaque FileScan (champ ReadSchema)."""
    return [len(schema.split(",")) for schema in re.findall(r"ReadSchema: struct<([^>]*)>", physical)]


def _first_line(pattern: str, plan: str) -> int | None:
    for index, line in enumerate(plan.splitlines()):
        if re.search(pattern, line):
            return index
    return None


def catalyst_observations(df: DataFrame, source_columns: int = 10) -> dict[str, bool]:
    """Optimisations repérées en comparant les plans (True = observée)."""
    plans = plan_sections(df)
    analyzed, optimized, physical = plans["analyzed"], plans["optimized"], plans["physical"]

    filters_before = _count(r"(?m)^\W*Filter ", analyzed)
    filters_after = _count(r"(?m)^\W*Filter ", optimized)
    read_columns = _read_columns(physical)

    join_line = _first_line(r"Join ", optimized)
    status_filter_line = _first_line(r"Filter .*status", optimized)
    analyzed_status_line = _first_line(r"Filter .*status", analyzed)
    analyzed_join_line = _first_line(r"Join ", analyzed)

    return {
        # CombineFilters : plusieurs filter() consécutifs fusionnés en un seul Filter avec AND
        "filtres_fusionnes": filters_before > 1 and filters_after < filters_before,
        # InferFiltersFromConstraints : isnotnull(...) ajouté sans avoir été écrit
        "isnotnull_infere": optimized.count("isnotnull(") > analyzed.count("isnotnull("),
        # ColumnPruning : le scan ne lit que les colonnes utiles
        "colonnes_elaguees": bool(read_columns) and min(read_columns) < source_columns,
        # Predicate pushdown : filtres transmis à la source de données
        "filtres_pousses_a_la_source": bool(re.search(r"PushedFilters: \[[^\]]+\]", physical)),
        # PushDownPredicates : filtre écrit après la jointure, exécuté avant
        "filtre_avant_jointure": (
            join_line is not None and status_filter_line is not None and analyzed_status_line is not None
            and analyzed_join_line is not None
            and analyzed_status_line < analyzed_join_line and status_filter_line > join_line
        ),
        # EliminateOuterJoin : LEFT JOIN suivi d'un filtre isNotNull devenu INNER JOIN
        "jointure_externe_eliminee": "Join LeftOuter" in analyzed and "Join Inner" in optimized,
        # Agrégation en deux phases : partielle sur chaque executor, finale après le shuffle
        "agregation_partielle": "partial_" in physical,
        # orderBy + limit exécutés sans tri global
        "tri_limite_combines": "TakeOrderedAndProject" in physical,
        "jointure_broadcast": "BroadcastHashJoin" in physical,
    }


def build_queries(spark: SparkSession, transactions_path: str | None = None, merchants_path: str | None = None):
    """Requêtes US-10 analysées, dans l'ordre de présentation."""
    from dataframe_analytics import filter_transactions, summarize_by_city, top_five_merchants
    from dataframe_loader import load_merchants, load_transactions
    from merchant_analytics import enrich_p2m_transactions, summarize_revenue_by_category

    transactions = load_transactions(spark, *([transactions_path] if transactions_path else []))
    merchants = load_merchants(spark, *([merchants_path] if merchants_path else []))
    return {
        "01-agregation-par-ville": summarize_by_city(transactions),
        "02-agregation-filtree-marrakech": summarize_by_city(
            filter_transactions(transactions, "P2M", "COMPLETED", "Marrakech")
        ),
        "03-top-cinq-commercants": top_five_merchants(transactions),
        "04-jointure-revenus-par-categorie": summarize_revenue_by_category(
            enrich_p2m_transactions(transactions, merchants)
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", default="/tmp/us13-plans", help="Dossier des fichiers explain(True).")
    args = parser.parse_args()

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from us13_benchmark import BENCHMARK_RESOURCES

    builder = SparkSession.builder.appName("SahlPay-US13-Execution-Plans")
    for key, value in BENCHMARK_RESOURCES.items():
        builder = builder.config(key, value)
    spark = (
        builder.config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        output = Path(args.output)
        output.mkdir(parents=True, exist_ok=True)
        queries = build_queries(spark)

        names = list(queries)
        observations = {name: catalyst_observations(df) for name, df in queries.items()}
        for name, df in queries.items():
            (output / f"{name}.txt").write_text(explain_text(df), encoding="utf-8")
            print(f"Plan enregistré : {output / name}.txt ({df.count()} lignes de résultat)")

        print("\n=== Optimisations Catalyst observées (✔ = présente) ===")
        print(f"{'Optimisation':<28} | " + " | ".join(name[:2] for name in names))
        for key in observations[names[0]]:
            marks = " | ".join("✔ " if observations[name][key] else "· " for name in names)
            print(f"{key:<28} | {marks}")
        print("\nRequêtes : " + " ; ".join(f"{name[:2]} = {name[3:]}" for name in names))

        print("\n=== explain(True) : 04-jointure-revenus-par-categorie ===")
        queries["04-jointure-revenus-par-categorie"].explain(True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
