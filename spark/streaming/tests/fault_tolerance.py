"""ST-22-01: fault-tolerance test harness (Silver and Gold).

    Harness(spark, "silver")
      .create_topic() / .publish(events) / .end_offsets()
      .path("data") / .path("checkpoint")        isolated paths
      .offset_batches(cp) / .commit_batches(cp)  offsets/ and commits/
      .batch_offsets(cp, n) / .source_start(cp)  content of offsets/n, sources/0/0
      .arm_crash() / .disarm_crash()             failure injection switch
      .run_until_crash(query)                    wait for the injected failure
      .cleanup()                                 delete topic and paths

Each harness uses its own Kafka topic (1 partition) and its own
folder: s3a://lake/_tests/us22/<run id>/ with
SAHLPAY_RUN_MINIO_TESTS=1, otherwise a local temporary folder.
Production topics, paths and checkpoints are never used.

The crash switch is a local file. While it exists, a filter added
to the query raises an exception inside the micro-batch: offsets/N
is written, commits/N is not, exactly like an executor failure.
Tests run in local[N] mode, where tasks see the driver's disk.
"""

import json
import os
import shutil
import tempfile

from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

from spark.streaming.kafka_source import KAFKA_BOOTSTRAP_SERVERS


USE_MINIO = os.environ.get("SAHLPAY_RUN_MINIO_TESTS") == "1"
TEST_ROOT = "s3a://lake/_tests/us22/"
CRASH_MESSAGE = "Injected failure (ST-22 crash switch)"


def build_test_spark(app_name: str) -> SparkSession:
    """local[2] session able to reach MinIO when enabled.

    One attempt per task: an injected failure fails the batch.
    """

    builder = (
        SparkSession.builder
        .master("local[2]")
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
    )

    if USE_MINIO:
        builder = (
            builder
            .config(
                "spark.hadoop.fs.s3a.access.key",
                os.environ["MINIO_ROOT_USER"],
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                os.environ["MINIO_ROOT_PASSWORD"],
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def crash_guard(switch_path: str):
    """UDF that fails while the crash switch file exists."""

    def guard(_value):
        if os.path.exists(switch_path):
            raise RuntimeError(CRASH_MESSAGE)
        return True

    return F.udf(guard, BooleanType())


def with_crash_switch(
        df: DataFrame,
        switch_path: str,
        column: str = "value",
) -> DataFrame:
    """Add the failure injection point to a streaming query.

    The filter keeps every row when the switch is off, so the
    query is the same before and after the crash.
    """

    return df.where(crash_guard(switch_path)(F.col(column)))


class Harness:

    def __init__(self, spark: SparkSession, name: str):
        self.spark = spark
        self.jvm = spark._jvm
        self.run_id = uuid4().hex[:12]
        self.topic = f"sahlpay-us22-{name}-{self.run_id}"

        self.local = tempfile.mkdtemp(prefix=f"us22-{name}-")
        self.crash_switch = os.path.join(self.local, "CRASH")

        if USE_MINIO:
            self.root = f"{TEST_ROOT}{self.run_id}/"
        else:
            self.root = "file://" + os.path.join(self.local, "lake") + "/"

        self.topic_created = False

    # Paths and file system (s3a or local).

    def path(self, name: str) -> str:
        return f"{self.root}{name.strip('/')}/"

    def hadoop_path(self, uri: str):
        return self.jvm.org.apache.hadoop.fs.Path(uri)

    def filesystem(self, uri: str):
        configuration = self.spark.sparkContext._jsc.hadoopConfiguration()
        return self.hadoop_path(uri).getFileSystem(configuration)

    def exists(self, uri: str) -> bool:
        return self.filesystem(uri).exists(self.hadoop_path(uri))

    def list_names(self, uri: str) -> list:
        if not self.exists(uri):
            return []
        return [
            status.getPath().getName()
            for status in self.filesystem(uri).listStatus(self.hadoop_path(uri))
        ]

    def read_text(self, uri: str) -> str:
        stream = self.filesystem(uri).open(self.hadoop_path(uri))
        reader = self.jvm.java.io.BufferedReader(
            self.jvm.java.io.InputStreamReader(stream, "UTF-8")
        )
        try:
            lines = []
            while True:
                line = reader.readLine()
                if line is None:
                    return "\n".join(lines)
                lines.append(line)
        finally:
            reader.close()

    def delete(self, uri: str) -> None:
        if self.exists(uri):
            self.filesystem(uri).delete(self.hadoop_path(uri), True)

    # Kafka topic and deterministic waves.

    def admin(self):
        properties = self.jvm.java.util.Properties()
        properties.setProperty("bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        properties.setProperty("default.api.timeout.ms", "30000")
        return self.jvm.org.apache.kafka.clients.admin.AdminClient.create(
            properties
        )

    def _wait(self, future):
        return future.get(30, self.jvm.java.util.concurrent.TimeUnit.SECONDS)

    def create_topic(self, partitions: int = 1) -> None:
        admin = self.admin()
        try:
            topic = self.jvm.org.apache.kafka.clients.admin.NewTopic(
                self.topic, partitions, 1
            )
            self._wait(
                admin.createTopics(
                    self.jvm.java.util.Collections.singletonList(topic)
                ).all()
            )
            self.topic_created = True
        finally:
            admin.close(self.jvm.java.time.Duration.ofSeconds(5))

    def topic_partitions(self) -> int:
        admin = self.admin()
        try:
            names = self.jvm.java.util.Collections.singletonList(self.topic)
            description = self._wait(
                admin.describeTopics(names).allTopicNames()
            ).get(self.topic)
            return description.partitions().size()
        finally:
            admin.close(self.jvm.java.time.Duration.ofSeconds(5))

    def topic_exists(self) -> bool:
        admin = self.admin()
        try:
            return self._wait(admin.listTopics().names()).contains(self.topic)
        finally:
            admin.close(self.jvm.java.time.Duration.ofSeconds(5))

    def delete_topic(self) -> None:
        if not self.topic_created:
            return
        admin = self.admin()
        try:
            self._wait(
                admin.deleteTopics(
                    self.jvm.java.util.Collections.singletonList(self.topic)
                ).all()
            )
            self.topic_created = False
        finally:
            admin.close(self.jvm.java.time.Duration.ofSeconds(5))

    def kafka_rows(self) -> list:
        return (
            self.spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", self.topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .selectExpr("partition", "offset", "CAST(value AS STRING) AS value")
            .collect()
        )

    def end_offsets(self) -> dict:
        """Next offset to read per partition, as stored by Spark."""

        ends = {}
        for row in self.kafka_rows():
            ends[str(row["partition"])] = max(
                ends.get(str(row["partition"]), 0), row["offset"] + 1
            )
        return ends

    def publish(self, events: list) -> dict:
        """Publish one wave (one Kafka write) and return end offsets."""

        (
            self.spark.createDataFrame(
                [(e["tx_id"], json.dumps(e)) for e in events],
                "key string, value string",
            )
            .coalesce(1)
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", self.topic)
            .option("kafka.acks", "all")
            .option("kafka.enable.idempotence", "true")
            .save()
        )
        return self.end_offsets()

    # Checkpoint content.

    def _batch_ids(self, uri: str) -> list:
        return sorted(int(n) for n in self.list_names(uri) if n.isdigit())

    def offset_batches(self, checkpoint: str) -> list:
        """Batches planned: offsets/N is written BEFORE processing."""

        return self._batch_ids(checkpoint + "offsets/")

    def commit_batches(self, checkpoint: str) -> list:
        """Batches finished: commits/N is written AFTER the sink."""

        return self._batch_ids(checkpoint + "commits/")

    def uncommitted_batches(self, checkpoint: str) -> list:
        committed = set(self.commit_batches(checkpoint))
        return [b for b in self.offset_batches(checkpoint) if b not in committed]

    def batch_offsets(self, checkpoint: str, batch: int) -> list:
        """Source offsets of offsets/N (one JSON per source).

        Line 1: version, line 2: batch metadata, then one line
        per source, e.g. {"<topic>": {"0": 5}} for Kafka.
        """

        lines = self.read_text(f"{checkpoint}offsets/{batch}").splitlines()
        return [json.loads(line) for line in lines[2:] if line.strip()]

    def kafka_offsets(self, checkpoint: str, batch: int) -> dict:
        """{partition: next offset} planned for a batch on our topic."""

        for source in self.batch_offsets(checkpoint, batch):
            if self.topic in source:
                return source[self.topic]
        return {}

    def batch_metadata(self, checkpoint: str, batch: int) -> dict:
        lines = self.read_text(f"{checkpoint}offsets/{batch}").splitlines()
        return json.loads(lines[1])

    def source_start(self, checkpoint: str) -> dict:
        """Initial Kafka offsets fixed at the first start (sources/0/0)."""

        text = self.read_text(checkpoint + "sources/0/0").replace("\x00", "")
        lines = [line for line in text.splitlines() if line.strip()]
        return json.loads(lines[-1])

    # Failure injection.

    def arm_crash(self) -> None:
        with open(self.crash_switch, "w", encoding="utf-8") as switch:
            switch.write("on\n")

    def disarm_crash(self) -> None:
        if os.path.exists(self.crash_switch):
            os.remove(self.crash_switch)

    def run_until_crash(self, query) -> Exception:
        """Wait for the injected failure; return the query error."""

        try:
            query.awaitTermination()
        except Exception as error:  # noqa: BLE001 - expected failure
            if CRASH_MESSAGE not in str(error):
                raise
            return error
        raise AssertionError("The query ended without the injected failure.")

    # Cleanup.

    def cleanup(self) -> None:
        for query in self.spark.streams.active:
            try:
                query.stop()
            except Exception:  # noqa: BLE001
                pass
        self.disarm_crash()
        try:
            self.delete_topic()
        finally:
            self.delete(self.root)
            shutil.rmtree(self.local, ignore_errors=True)
