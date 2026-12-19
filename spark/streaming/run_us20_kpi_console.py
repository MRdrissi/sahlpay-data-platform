"""ST-20-05: Controlled Kafka-to-KPI streaming demonstration.

Uses an isolated Kafka topic and temporary local Silver
Parquet files. Production data and checkpoints are untouched.
"""

import argparse
import json
import re
import tempfile

from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import (
    TRANSACTION_SCHEMA,
    load_merchants,
)

from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    read_kafka_stream,
)

from spark.streaming.json_parser import parse_transactions

from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA
from spark.streaming.silver_dedup import validate_and_deduplicate
from spark.streaming.silver_enrichment import enrich_transactions

from spark.streaming.us20_tumbling import aggregate_city_tumbling
from spark.streaming.us20_sliding import aggregate_city_sliding
from spark.streaming.us20_session import aggregate_wallet_sessions

from spark.streaming.tests.test_us20_tumbling import (
    EXPECTED as TUMBLING_EXPECTED,
    make_event,
    as_dict,
)

from spark.streaming.tests.test_us20_sliding import (
    EXPECTED as SLIDING_EXPECTED,
)

from spark.streaming.tests.test_us20_session import (
    SESSION_BATCH_1,
    SESSION_BATCH_2,
    SESSION_BATCH_3,
    EXPECTED as SESSION_EXPECTED,
    as_session_dict,
)


MERCHANTS_FIXTURE = (
        Path(__file__).resolve().parents[1]
        / "batch"
        / "tests"
        / "fixtures"
        / "dataframes"
        / "merchants.json"
)


def publish_events(spark, topic, events):
    """Publish controlled transaction events to Kafka."""

    fields = TRANSACTION_SCHEMA.fieldNames()

    messages = [
        (
            json.dumps({
                field: event[field]
                for field in fields
            }),
        )
        for event in events
    ]

    (
        spark.createDataFrame(messages, "value string")
        .coalesce(1)
        .write
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("topic", topic)
        .save()
    )


def assert_empty_topic(spark, topic):
    """Refuse to publish into a topic containing existing data."""

    existing = (
        spark.read
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .count()
    )

    if existing:
        raise RuntimeError("Validation topic must be empty.")


def wait_for_query(query):
    """Wait for a bounded streaming query."""

    try:

        if not query.awaitTermination(180):
            raise RuntimeError("Streaming query timed out.")

    finally:

        if query.isActive:
            query.stop()


def build_temporary_silver(spark, topic, root):
    """Use official Silver transformations with a test-only sink."""

    merchants = load_merchants(
        spark,
        str(MERCHANTS_FIXTURE),
    )

    raw = parse_transactions(
        read_kafka_stream(
            spark,
            topic=topic,
            starting_offsets="earliest",
        )
    )

    clean = validate_and_deduplicate(raw)

    silver = enrich_transactions(clean, merchants)

    destination = (root / "silver").as_uri()

    query = (
        silver.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "checkpointLocation",
            (root / "silver-checkpoint").as_uri(),
        )
        .trigger(availableNow=True)
        .start(destination)
    )

    wait_for_query(query)

    persisted = spark.read.parquet(destination)

    rows = persisted.count()

    unique_pairs = persisted.select(
        "tx_id",
        "status",
    ).distinct().count()

    print("\n===== TEMPORARY SILVER VALIDATION =====")
    print("Silver rows:", rows)
    print("Distinct transaction/status pairs:", unique_pairs)

    if rows != 8 or unique_pairs != 8:
        raise RuntimeError("Unexpected temporary Silver contents.")

    return destination


def validate_kpi(
        spark,
        root,
        silver_path,
        name,
        aggregator,
        expected,
        normalize,
        order_columns,
):
    """Run one independent KPI stream and verify its results."""

    stream = (
        spark.readStream
        .schema(SILVER_CLEAN_SCHEMA)
        .parquet(silver_path)
    )

    result = aggregator(stream)

    table_name = f"us20_demo_{name}"

    query = (
        result.writeStream
        .format("memory")
        .queryName(table_name)
        .outputMode("append")
        .option(
            "checkpointLocation",
            (root / f"{name}-checkpoint").as_uri(),
        )
        .trigger(availableNow=True)
        .start()
    )

    wait_for_query(query)

    try:

        persisted = spark.table(table_name)

        actual = normalize(persisted)

        if actual != expected:
            raise RuntimeError(
                f"{name}: unexpected KPI values.\n"
                f"Expected: {expected}\n"
                f"Actual: {actual}"
            )

        print(f"\n===== {name.upper()} KPIs =====")

        persisted.orderBy(*order_columns).show(truncate=False)

        print("Result rows:", persisted.count())
        print("Validation:", "OK")

        return len(actual)

    finally:

        spark.catalog.dropTempView(table_name)


def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--topic",
        required=True,
        help="Fresh, isolated US-20 validation topic",
    )

    args = parser.parse_args()

    if not re.fullmatch(
            r"sahlpay-us20-test-[a-f0-9]{32}",
            args.topic,
    ):
        parser.error("Use a fresh US-20 test topic with a UUID.")

    spark = (
        SparkSession.builder
        .appName("SahlPay-US20-KPI-Validation")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.streaming.noDataMicroBatches.enabled",
            "true",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        assert_empty_topic(spark, args.topic)

        reference_events = (
                SESSION_BATCH_1
                + SESSION_BATCH_2
                + SESSION_BATCH_3
        )

        clock_events = [
            make_event(9, 50, "Fes", "COMPLETED", 10),
            make_event(10, 51, "Fes", "COMPLETED", 10),
        ]

        # Deliberate exact duplicate.
        events = (
                reference_events
                + clock_events
                + [reference_events[0]]
        )

        print("\n===== KAFKA VALIDATION =====")
        print("Topic:", args.topic)
        print("Messages to publish:", len(events))
        print("Reference events:", len(reference_events))

        publish_events(spark, args.topic, events)

        with tempfile.TemporaryDirectory(
                prefix="sahlpay-us20-",
        ) as directory:

            root = Path(directory)

            silver_path = build_temporary_silver(
                spark,
                args.topic,
                root,
            )

            tumbling_rows = validate_kpi(
                spark,
                root,
                silver_path,
                "tumbling",
                aggregate_city_tumbling,
                TUMBLING_EXPECTED,
                as_dict,
                ("window_start", "city"),
            )

            sliding_rows = validate_kpi(
                spark,
                root,
                silver_path,
                "sliding",
                aggregate_city_sliding,
                SLIDING_EXPECTED,
                as_dict,
                ("window_start", "city"),
            )

            session_rows = validate_kpi(
                spark,
                root,
                silver_path,
                "session",
                aggregate_wallet_sessions,
                SESSION_EXPECTED,
                as_session_dict,
                ("payer_wallet", "session_start"),
            )

            print("\n===== US-20 FINAL SUMMARY =====")
            print("Kafka messages: 9")
            print("Clean Silver rows: 8")
            print("Reference events: 6")
            print("Tumbling rows:", tumbling_rows)
            print("Sliding rows:", sliding_rows)
            print("Session rows:", session_rows)
            print("Overall validation: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()