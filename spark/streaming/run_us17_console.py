"""US-17 demo: Kafka -> parsing -> city/status aggregation -> console.

Start this script first, then the producer (--rate 20).
The full table is printed every 5 seconds in complete mode.
"""

import argparse

from pyspark.sql import SparkSession

from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.us17_console import start_city_status_console


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--duration", type=int, default=90,
        help="Seconds before the query is stopped (default 90).",
    )
    parser.add_argument(
        "--processing-time", default="5 seconds",
        help="Micro-batch trigger interval (default 5 seconds).",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("SahlPay-US17-CityStatus-Console")
        .config("spark.sql.session.timeZone", "UTC")
        # Small state: 4 partitions instead of 200 on 2 workers.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    transactions = parse_transactions(read_kafka_stream(spark))
    query = start_city_status_console(
        transactions, processing_time=args.processing_time
    )

    print(
        f"US-17 console started ({args.duration} s). "
        "Launch the producer now.",
        flush=True,
    )

    query.awaitTermination(args.duration)

    batches = [
        (p["batchId"], p["numInputRows"])
        for p in query.recentProgress
    ]
    query.stop()

    non_empty = [b for b in batches if b[1] > 0]
    total = sum(rows for _, rows in batches)

    print("\n=== US-17 summary ===")
    print(f"Micro-batches        : {len(batches)}")
    print(f"Non-empty batches    : {len(non_empty)}")
    print(f"Events aggregated    : {total}")
    for batch_id, rows in non_empty:
        print(f"  batch {batch_id:>3} : {rows} events")

    spark.stop()


if __name__ == "__main__":
    main()
