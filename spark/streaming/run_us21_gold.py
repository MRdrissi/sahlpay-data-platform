"""ST-21-02: feed the three Gold Delta tables from Silver.

    Silver Parquet (US-19, readStream)
        -> aggregate_city_tumbling   -> Gold kpi_city_10min
        -> aggregate_city_sliding    -> Gold kpi_city_sliding
        -> aggregate_wallet_sessions -> Gold wallet_sessions

Three independent streaming queries, each with its own Delta
table and checkpoint (ST-21-01). Run it while the Silver stream
(run_silver_stream.py) is fed by Kafka.
"""

import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from spark.streaming.silver_contract import (
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)
from spark.streaming.category_kpi import (
    aggregate_city_category,
    aggregate_city_category_sliding,
)
from spark.streaming.us20_session import aggregate_wallet_sessions
from spark.streaming.us20_sliding import aggregate_city_sliding
from spark.streaming.us20_tumbling import aggregate_city_tumbling
from spark.streaming.us21_gold_delta import (
    DEFAULT_PROCESSING_TIME,
    GOLD_KPI_CITY_10MIN,
    GOLD_KPI_CITY_CATEGORY,
    GOLD_KPI_CITY_CATEGORY_SLIDING,
    GOLD_KPI_CITY_SLIDING,
    GOLD_WALLET_SESSIONS,
    start_gold_delta_sink,
)


# Gold table -> US-20 KPI function.
GOLD_JOBS = (
    (GOLD_KPI_CITY_10MIN, aggregate_city_tumbling),
    (GOLD_KPI_CITY_SLIDING, aggregate_city_sliding),
    (GOLD_WALLET_SESSIONS, aggregate_wallet_sessions),
    (GOLD_KPI_CITY_CATEGORY, aggregate_city_category),
    (GOLD_KPI_CITY_CATEGORY_SLIDING, aggregate_city_category_sliding),
)


def read_silver_stream(
        spark: SparkSession,
        path: str = SILVER_CLEAN_PATH,
        max_files_per_trigger: int = None,
) -> DataFrame:
    """Read the partitioned Silver Parquet folder as a stream.

    The schema is mandatory for a streaming file source.
    """

    reader = spark.readStream.schema(SILVER_CLEAN_SCHEMA)

    if max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", max_files_per_trigger)

    return reader.parquet(path)


def start_gold_queries(
        silver: DataFrame,
        *,
        locations: dict = None,
        processing_time: str = DEFAULT_PROCESSING_TIME,
        available_now: bool = False,
) -> dict:
    """Start one Delta query per Gold table.

    locations: optional {table name: (table path, checkpoint path)}
    used by tests to write outside the production lake.
    Returns {table name: StreamingQuery}.
    """

    queries = {}

    try:
        for table, kpi in GOLD_JOBS:
            path, checkpoint = (locations or {}).get(
                table.name, (table.path, table.checkpoint_path)
            )

            queries[table.name] = start_gold_delta_sink(
                kpi(silver),
                path,
                checkpoint,
                processing_time=processing_time,
                available_now=available_now,
                query_name=f"gold_{table.name}",
            )
    except Exception:
        stop_queries(queries)
        raise

    return queries


def stop_queries(queries: dict) -> None:
    """Stop every query, even if one of them fails to stop."""

    for query in queries.values():
        try:
            query.stop()
        except Exception as error:  # noqa: BLE001
            print(f"Could not stop {query.name}: {error}")


def delta_version(spark: SparkSession, path: str) -> int:
    """Latest version of a Delta table (-1 if not created yet)."""

    try:
        history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    except Exception:  # noqa: BLE001 - table not created yet
        return -1

    return history.agg({"version": "max"}).first()[0]


def build_spark(app_name: str) -> SparkSession:
    """Spark session able to read Silver and write Gold on MinIO.

    The MinIO credentials come from the Jupyter environment,
    as in run_silver_stream.py.
    """

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config(
            "spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"]
        )
        .config("spark.sql.session.timeZone", "UTC")
        # Stateful windows: fixed before the first start, then
        # stored in each checkpoint.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    return spark


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--duration", type=int, default=180,
        help="Seconds before the queries are stopped (default 180, 0 = until killed).",
    )
    parser.add_argument(
        "--processing-time", default=DEFAULT_PROCESSING_TIME,
        help="Micro-batch trigger interval (default 30 seconds).",
    )
    parser.add_argument(
        "--available-now", action="store_true",
        help="Process the Silver files already present, then stop.",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    spark = build_spark("SahlPay-US21-Gold")

    queries = start_gold_queries(
        read_silver_stream(spark),
        processing_time=args.processing_time,
        available_now=args.available_now,
    )

    print(f"US-21 Gold started: {', '.join(queries)}", flush=True)

    try:
        if args.available_now:
            for query in queries.values():
                query.awaitTermination()
        else:
            deadline = time.time() + args.duration
            while not args.duration or time.time() < deadline:
                if any(not q.isActive for q in queries.values()):
                    break
                time.sleep(5)
    finally:
        stop_queries(queries)

    print("\n=== US-21 Gold summary ===")
    for table, _ in GOLD_JOBS:
        version = delta_version(spark, table.path)
        rows = (
            spark.read.format("delta").load(table.path).count()
            if version >= 0 else 0
        )
        print(f"{table.name:<18} version {version:>3}   rows {rows}")

    spark.stop()


if __name__ == "__main__":
    main()
