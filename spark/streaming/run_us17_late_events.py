"""US-17 ST-17-04 demo on the real Kafka topic.

The script publishes the deterministic scenario itself, one
step at a time, and shows after each step the watermark, the
windows emitted in append mode and the rows dropped.
Do NOT run the random producer at the same time.
"""

from pyspark.sql import SparkSession

from spark.streaming.json_parser import parse_transactions
from spark.streaming.kafka_source import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    read_kafka_stream,
)
from spark.streaming.us17_aggregations import aggregate_with_watermark
from spark.streaming.us17_late_events import (
    EXPECTED_DROPPED,
    EXPECTED_WINDOWS,
    STEPS,
    current_watermark,
    dropped_rows,
    emitted_windows,
    run_step,
    step_json_lines,
    watermark_string,
)


TABLE = "us17_late_events_demo"


def publish(spark, step):
    """Write the step's events to Kafka with a batch job."""

    (
        spark.createDataFrame(
            [(line,) for line in step_json_lines(step)], ["value"]
        )
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", KAFKA_TOPIC)
        .save()
    )


def mark(ok):
    return "OK" if ok else "ECHEC"


def main():
    spark = (
        SparkSession.builder
        .appName("SahlPay-US17-LateEvents-Demo")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    query = (
        aggregate_with_watermark(parse_transactions(read_kafka_stream(spark)))
        .writeStream
        .format("memory")
        .queryName(TABLE)
        .outputMode("append")
        .start()
    )
    run_step(query)  # first (empty) batch: offsets fixed at "latest"

    all_ok = True

    for step in STEPS:
        publish(spark, step)
        run_step(query)

        watermark = current_watermark(query)
        expected = watermark_string(step.expected_watermark)
        all_ok &= watermark == expected
        times = ", ".join(hhmm for _, hhmm in step.events)

        print(f"\n=== {step.label} ===")
        print(f"Événement(s) envoyé(s) : {times}")
        print(f"Watermark              : {watermark} "
              f"(attendu {expected}) {mark(watermark == expected)}")
        print(f"Lignes ignorées        : {dropped_rows(query)}")
        print("Fenêtres définitives émises (append) :")
        spark.table(TABLE).orderBy("window_start").show(truncate=False)

    windows = emitted_windows(spark.table(TABLE).collect())
    dropped = dropped_rows(query)
    query.stop()

    all_ok &= windows == EXPECTED_WINDOWS and dropped == EXPECTED_DROPPED

    print("=== US-17 ST-17-04 bilan ===")
    print(f"Fenêtres émises : {windows}")
    print(f"Attendu         : {EXPECTED_WINDOWS} "
          f"{mark(windows == EXPECTED_WINDOWS)}")
    print(f"Ignorées        : {dropped} (attendu {EXPECTED_DROPPED}) "
          f"{mark(dropped == EXPECTED_DROPPED)}")
    print(f"Scénario        : {mark(all_ok)}")

    spark.stop()


if __name__ == "__main__":
    main()
