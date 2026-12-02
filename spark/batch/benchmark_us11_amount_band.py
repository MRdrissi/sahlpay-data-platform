"""
ST-11-04 — Benchmark UDF Python vs fonctions natives Spark.

Protocole :
- 50 000 transactions Bronze
- Même DataFrame d'entrée, mis en cache
- 2 échauffements par méthode
- 7 mesures par méthode
- Ordre alterné
- Classification réellement évaluée via groupBy
- Comparaison des plans physiques et des médianes

Variable requise : SAHLPAY_BRONZE_PATH
"""

import os
import sys
import time
from pathlib import Path
from statistics import median

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import load_transactions
from spark.batch.us11_amount_band import (
    add_amount_band_udf,
    add_amount_band_native,
)

WARMUPS = 2
REPETITIONS = 7
EXPECTED_ROWS = 50_000

METHODS = {
    "udf": add_amount_band_udf,
    "native": add_amount_band_native,
}


def bronze_path():
    value = os.environ.get("SAHLPAY_BRONZE_PATH")

    if not value:
        raise RuntimeError(
            "SAHLPAY_BRONZE_PATH doit être défini."
        )

    if value.startswith(("s3a://", "file://")):
        return value

    file = Path(value).expanduser().resolve()

    if not file.is_file():
        raise FileNotFoundError(file)

    return file.as_uri()


def classification_query(base_df, method):
    """Construit la même agrégation pour chaque méthode."""
    classified = METHODS[method](base_df)

    return classified.groupBy("amount_band").count()


def run_once(base_df, method):
    """Exécute réellement la classification et mesure sa durée."""
    query = classification_query(base_df, method)

    start = time.perf_counter()

    rows = query.collect()

    elapsed = time.perf_counter() - start

    distribution = {
        row["amount_band"]: row["count"]
        for row in rows
    }

    return elapsed, distribution


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SahlPay-ST-11-04-Benchmark")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    base_df = None

    try:
        print("=== ENVIRONNEMENT ===")
        print("Python :", sys.version.split()[0])
        print("Spark  :", spark.version)
        print("Master :", spark.sparkContext.master)
        print("Source :", bronze_path())
        print("Warmups:", WARMUPS)
        print("Mesures:", REPETITIONS)

        # Conserver les doublons de Bronze.
        # Standardiser le nombre de partitions d'entrée.
        base_df = (
            load_transactions(spark, path=bronze_path())
            .select("amount_mad")
            .repartition(2)
            .cache()
        )

        total = base_df.count()

        print("\nÉvénements :", total)
        print("Partitions :", base_df.rdd.getNumPartitions())

        if total != EXPECTED_ROWS:
            raise AssertionError(
                f"Attendu {EXPECTED_ROWS}, obtenu {total}"
            )

        print("\n=== PLAN PHYSIQUE : UDF ===")
        classification_query(
            base_df, "udf"
        ).explain(mode="formatted")

        print("\n=== PLAN PHYSIQUE : NATIF ===")
        classification_query(
            base_df, "native"
        ).explain(mode="formatted")

        reference = None
        measurements = {"udf": [], "native": []}

        print("\n=== ÉCHAUFFEMENTS ===")

        for i in range(WARMUPS):
            order = (
                ("udf", "native")
                if i % 2 == 0
                else ("native", "udf")
            )

            for method in order:
                _, distribution = run_once(base_df, method)

                if reference is None:
                    reference = distribution

                if distribution != reference:
                    raise AssertionError(
                        f"Divergence détectée : {method}"
                    )

                print(
                    f"Échauffement {i + 1} : "
                    f"{method} OK"
                )

        print("\n=== MESURES ===")

        for i in range(REPETITIONS):
            order = (
                ("udf", "native")
                if i % 2 == 0
                else ("native", "udf")
            )

            for method in order:
                elapsed, distribution = run_once(
                    base_df, method
                )

                if distribution != reference:
                    raise AssertionError(
                        f"Divergence à l'itération {i + 1}"
                    )

                measurements[method].append(elapsed)

                print(
                    f"Tour {i + 1} | "
                    f"{method:6s} | {elapsed:.4f} s"
                )

        print("\n=== DISTRIBUTION ===")

        for band, count in sorted(
                reference.items(),
                key=lambda item: str(item[0])
        ):
            print(f"{str(band):10s}: {count}")

        if sum(reference.values()) != total:
            raise AssertionError(
                "Nombre de transactions incohérent"
            )

        udf_median = median(measurements["udf"])
        native_median = median(measurements["native"])

        print("\n=== RÉSULTATS FINAUX ===")

        for method in METHODS:
            durations = measurements[method]

            print(
                f"{method:6s} : "
                f"{[round(t, 4) for t in durations]}"
            )

        print(f"Médiane UDF    : {udf_median:.4f} s")
        print(f"Médiane native : {native_median:.4f} s")

        ratio = udf_median / native_median

        print(f"Ratio UDF/native : {ratio:.2f}x")
        print("Divergences      : 0")
        print("BENCHMARK TERMINÉ AVEC SUCCÈS")

    finally:
        if base_df is not None:
            base_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
