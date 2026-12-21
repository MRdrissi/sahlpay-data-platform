"""ST-19-04: Run the streaming Silver layer.

Kafka -> parse -> validate/deduplicate -> enrich -> Parquet in MinIO
(s3a://lake/silver/transactions_clean/, partitioned by city/event_date).

Start this script first, then the producer (--rate 20).
The query is stopped after --duration seconds; it resumes from its
checkpoint on the next start.
"""

import argparse
import os

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import MERCHANTS_PATH, TIMEZONE, load_merchants
from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.silver_contract import (
    SILVER_CHECKPOINT_PATH,
    SILVER_CLEAN_PATH,
)
from spark.streaming.silver_sink import start_silver_sink, to_silver


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--duration", type=int, default=120,
        help="Seconds before the query is stopped (default 120, 0 = until killed).",
    )
    parser.add_argument(
        "--processing-time", default="10 seconds",
        help="Micro-batch trigger interval (default 10 seconds).",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("SahlPay-Silver-Stream")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config(
            "spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"]
        )
        .config("spark.sql.session.timeZone", TIMEZONE)
        # Stateful deduplication: fixed before the first start,
        # then stored in the checkpoint.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    merchants = load_merchants(spark, MERCHANTS_PATH).cache()
    print(f"Merchants loaded: {merchants.count()}", flush=True)

    silver = to_silver(parse_transactions(read_kafka_stream(spark)), merchants)
    query = start_silver_sink(silver, processing_time=args.processing_time)

    print(
        f"Silver stream started ({args.duration} s).\n"
        f"  Data       : {SILVER_CLEAN_PATH}\n"
        f"  Checkpoint : {SILVER_CHECKPOINT_PATH}\n"
        "Launch the producer now.",
        flush=True,
    )

    try:
        query.awaitTermination(args.duration or None)
    finally:
        progress = list(query.recentProgress)
        query.stop()

    print("\n=== Silver stream summary ===")
    print(f"Micro-batches      : {len(progress)}")
    print(f"Input rows (Kafka) : {sum(p['numInputRows'] for p in progress)}")
    for p in progress:
        if p["numInputRows"] == 0:
            continue
        (state,) = p["stateOperators"]
        print(
            f"  batch {p['batchId']:>3} : {p['numInputRows']:>4} in, "
            f"{state['numRowsUpdated']:>4} written, "
            f"{state['numRowsDroppedByWatermark']:>2} late, "
            f"watermark {p['eventTime'].get('watermark')}"
        )

    spark.stop()


if __name__ == "__main__":
    main()
