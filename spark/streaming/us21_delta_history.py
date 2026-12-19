"""ST-21-03: read the history of the Gold Delta tables.

    describe_history  -> DESCRIBE HISTORY with streaming details
    read_version      -> time travel by version (versionAsOf)
    read_at           -> time travel by date (timestampAsOf)
    compare_versions  -> rows added / removed between two versions

Each streaming write is a STREAMING UPDATE commit carrying the
micro-batch number (epochId) and the query id (queryId): this
is how Delta avoids writing the same micro-batch twice.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


STREAMING_UPDATE = "STREAMING UPDATE"


def describe_history(spark: SparkSession, path: str) -> DataFrame:
    """Readable DESCRIBE HISTORY, oldest version first."""

    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")

    return (
        history
        .select(
            "version",
            "timestamp",
            "operation",
            F.col("operationParameters")["epochId"]
            .cast("long").alias("epoch_id"),
            F.col("operationParameters")["queryId"].alias("query_id"),
            F.col("operationParameters")["outputMode"].alias("output_mode"),
            F.col("operationMetrics")["numOutputRows"]
            .cast("long").alias("num_output_rows"),
        )
        .orderBy("version")
    )


def latest_version(spark: SparkSession, path: str) -> int:
    return describe_history(spark, path).agg(F.max("version")).first()[0]


def read_version(spark: SparkSession, path: str, version: int) -> DataFrame:
    """Table as it was at a given version."""

    latest = latest_version(spark, path)

    if not 0 <= version <= latest:
        raise ValueError(
            f"Version {version} does not exist (versions 0 to {latest})."
        )

    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(path)
    )


def read_at(spark: SparkSession, path: str, timestamp: str) -> DataFrame:
    """Table as it was at a given date (session time zone).

    Delta returns the last version committed at or before it.
    """

    return (
        spark.read.format("delta")
        .option("timestampAsOf", timestamp)
        .load(path)
    )


@dataclass
class VersionDiff:
    old_version: int
    new_version: int
    old_count: int
    new_count: int
    added: DataFrame
    removed: DataFrame

    @property
    def added_count(self) -> int:
        return self.added.count()

    @property
    def removed_count(self) -> int:
        return self.removed.count()


def compare_versions(
        spark: SparkSession,
        path: str,
        old_version: int,
        new_version: int,
) -> VersionDiff:
    """Rows added and removed between two versions.

    In append mode nothing is ever removed.
    """

    old = read_version(spark, path, old_version)
    new = read_version(spark, path, new_version)

    return VersionDiff(
        old_version=old_version,
        new_version=new_version,
        old_count=old.count(),
        new_count=new.count(),
        added=new.exceptAll(old),
        removed=old.exceptAll(new),
    )
