"""Reusable Kafka source for Spark Structured Streaming."""

from pyspark.sql import DataFrame, SparkSession


KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "transactions"
STARTING_OFFSETS = "latest"


def read_kafka_stream(
        spark: SparkSession,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        topic: str = KAFKA_TOPIC,
        starting_offsets: str = STARTING_OFFSETS,
) -> DataFrame:
    """Create a streaming DataFrame from a Kafka topic."""

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .load()
    )