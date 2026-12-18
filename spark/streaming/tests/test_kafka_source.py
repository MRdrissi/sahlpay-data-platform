"""Tests for the reusable Kafka streaming source."""

import unittest

from unittest.mock import MagicMock

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BinaryType,
    StringType,
    IntegerType,
    LongType,
    TimestampType,
)

from kafka_source import read_kafka_stream


class TestKafkaSource(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US14-KafkaSource-Tests")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_is_streaming(self):
        stream = read_kafka_stream(self.spark)

        self.assertTrue(stream.isStreaming)

    def test_kafka_schema(self):
        stream = read_kafka_stream(self.spark)

        expected = {
            "key": BinaryType(),
            "value": BinaryType(),
            "topic": StringType(),
            "partition": IntegerType(),
            "offset": LongType(),
            "timestamp": TimestampType(),
            "timestampType": IntegerType(),
        }

        actual = {
            field.name: field.dataType
            for field in stream.schema.fields
        }

        self.assertEqual(actual, expected)

    def test_earliest_offsets(self):
        stream = read_kafka_stream(
            self.spark,
            starting_offsets="earliest",
        )

        self.assertTrue(stream.isStreaming)

    def test_default_configuration(self):
        spark = MagicMock()
        reader = spark.readStream.format.return_value
        reader.option.return_value = reader

        result = read_kafka_stream(spark)

        spark.readStream.format.assert_called_once_with("kafka")

        reader.option.assert_any_call(
            "kafka.bootstrap.servers", "kafka:9092"
        )

        reader.option.assert_any_call(
            "subscribe", "transactions"
        )

        reader.option.assert_any_call(
            "startingOffsets", "latest"
        )

        reader.load.assert_called_once_with()

        self.assertIs(result, reader.load.return_value)

    def test_custom_configuration(self):
        spark = MagicMock()
        reader = spark.readStream.format.return_value
        reader.option.return_value = reader

        read_kafka_stream(
            spark,
            bootstrap_servers="custom-broker:9092",
            topic="test-transactions",
            starting_offsets="earliest",
        )

        reader.option.assert_any_call(
            "kafka.bootstrap.servers", "custom-broker:9092"
        )

        reader.option.assert_any_call(
            "subscribe", "test-transactions"
        )

        reader.option.assert_any_call(
            "startingOffsets", "earliest"
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)