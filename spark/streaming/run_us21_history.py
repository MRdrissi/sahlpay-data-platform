"""ST-21-03: show the history and time travel of the Gold tables.

Run it after run_us21_gold.py. For each Gold table: the
DESCRIBE HISTORY, the content at version 0 compared with the
current version, and the rows added by the last version.
"""

import argparse

from spark.streaming.run_us21_gold import build_spark
from spark.streaming.us21_delta_history import (
    compare_versions,
    describe_history,
    latest_version,
    read_version,
)
from spark.streaming.us21_gold_delta import GOLD_TABLES


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--table",
        choices=[table.name for table in GOLD_TABLES],
        help="Only this Gold table (default: all three).",
    )
    parser.add_argument(
        "--rows", type=int, default=20,
        help="History rows to display (default 20).",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    spark = build_spark("SahlPay-US21-History")

    tables = [
        table for table in GOLD_TABLES
        if args.table in (None, table.name)
    ]

    for table in tables:
        print(f"\n===== {table.name} : {table.path} =====")

        try:
            latest = latest_version(spark, table.path)
        except Exception as error:  # noqa: BLE001 - not created yet
            print(f"Table not available yet: {error}")
            continue

        print("DESCRIBE HISTORY :")
        (
            describe_history(spark, table.path)
            .orderBy("version", ascending=False)
            .show(args.rows, truncate=False)
        )

        current = read_version(spark, table.path, latest).count()
        initial = read_version(spark, table.path, 0).count()

        print(f"Time travel : version 0 = {initial} lignes, "
              f"version {latest} (actuelle) = {current} lignes")

        if latest >= 1:
            diff = compare_versions(spark, table.path, latest - 1, latest)
            print(f"Version {latest - 1} -> {latest} : "
                  f"+{diff.added_count} ajoutées, "
                  f"-{diff.removed_count} supprimées")

    spark.stop()


if __name__ == "__main__":
    main()
