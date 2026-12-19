"""ST-21-04: check that Gold is consistent with Silver.

For every closed 10-minute window written in Gold
kpi_city_10min, the event count and the total amount must be
those recomputed in batch from Silver for the same city and
window.

A Silver row can be missing from Gold only if it arrived too
late: the KPI watermark (10 minutes) dropped it while the
Silver deduplication watermark (15 minutes) kept it. Gold can
therefore never be greater than Silver.
"""

import sys

from pyspark.sql import functions as F

from spark.streaming.run_us21_gold import build_spark
from spark.streaming.silver_contract import (
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)
from spark.streaming.us20_kpi_contract import (
    TOTAL_AMOUNT_TYPE,
    TUMBLING_DURATION,
)
from spark.streaming.us21_gold_delta import GOLD_KPI_CITY_10MIN


def silver_by_window(silver):
    """Batch recomputation of the tumbling KPI from Silver."""

    return (
        silver
        .groupBy(
            F.window("event_time", TUMBLING_DURATION).alias("window"),
            "city",
        )
        .agg(
            F.count("*").alias("silver_count"),
            F.sum("amount_mad").cast(TOTAL_AMOUNT_TYPE).alias("silver_total"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            "city",
            "silver_count",
            "silver_total",
        )
    )


def compare(gold, silver):
    """One row per Gold window with the Silver values beside it."""

    return (
        gold.select(
            "window_start",
            "window_end",
            "city",
            F.col("event_count").alias("gold_count"),
            F.col("total_mad").alias("gold_total"),
        )
        .join(silver_by_window(silver), ["window_start", "city"], "left")
        .withColumn("missing_rows", F.col("silver_count") - F.col("gold_count"))
        .withColumn("missing_mad", F.col("silver_total") - F.col("gold_total"))
        .withColumn(
            "status",
            F.when(
                (F.col("missing_rows") == 0) & (F.col("missing_mad") == 0),
                F.lit("IDENTIQUE"),
            )
            .when(F.col("missing_rows") > 0, F.lit("RETARDATAIRES"))
            .otherwise(F.lit("ERREUR")),
        )
    )


def main():
    spark = build_spark("SahlPay-US21-Check")

    gold = spark.read.format("delta").load(GOLD_KPI_CITY_10MIN.path)
    silver = spark.read.schema(SILVER_CLEAN_SCHEMA).parquet(SILVER_CLEAN_PATH)

    result = compare(gold, silver).cache()

    duplicates = (
        gold.groupBy("window_start", "city").count()
        .where(F.col("count") > 1).count()
    )
    by_status = {
        row["status"]: row["count"]
        for row in result.groupBy("status").count().collect()
    }
    totals = result.agg(
        F.sum("gold_count").alias("gold_rows"),
        F.sum("silver_count").alias("silver_rows"),
        F.sum("gold_total").alias("gold_mad"),
        F.sum("silver_total").alias("silver_mad"),
    ).first()

    print("\n=== US-21 contrôle Gold kpi_city_10min = Silver ===")
    print("Exemple de fenêtres closes :")
    (
        result
        .orderBy(F.col("window_start").desc(), "city")
        .select(
            "window_start", "city", "gold_count", "silver_count",
            "gold_total", "silver_total", "status",
        )
        .show(12, truncate=False)
    )

    if by_status.get("RETARDATAIRES"):
        print("Fenêtres avec retardataires écartés par le watermark :")
        (
            result.where(F.col("status") == "RETARDATAIRES")
            .select("window_start", "city", "missing_rows", "missing_mad")
            .orderBy("window_start", "city")
            .show(20, truncate=False)
        )

    print(f"Fenêtres closes dans Gold   : {result.count()}")
    print(f"  identiques à Silver       : {by_status.get('IDENTIQUE', 0)}")
    print(f"  retardataires écartés     : {by_status.get('RETARDATAIRES', 0)}")
    print(f"  erreurs (Gold > Silver)   : {by_status.get('ERREUR', 0)}")
    print(f"Fenêtres en double dans Gold: {duplicates}")
    print(f"Lignes  Gold / Silver       : {totals['gold_rows']} / "
          f"{totals['silver_rows']}")
    print(f"Montant Gold / Silver (MAD) : {totals['gold_mad']} / "
          f"{totals['silver_mad']}")

    ok = by_status.get("ERREUR", 0) == 0 and duplicates == 0
    print(f"Contrôle                    : {'OK' if ok else 'ECHEC'}")

    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
