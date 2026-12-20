"""Exercise ST-23-03 on temporary local Parquet directories, without MinIO."""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession, functions as F

from graph.graphframes import run_us23_graph as job
from graph.graphframes.graph_contract import SILVER_SCHEMA


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("SahlPay-US23-Publication")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture()
def paths(spark, tmp_path, monkeypatch):
    source = Path(__file__).resolve().parents[1] / "fixtures/us23/transactions.jsonl"
    silver = spark.read.schema(SILVER_SCHEMA).json(source.as_uri())
    silver.write.partitionBy("city").parquet((tmp_path / "silver").as_uri())
    monkeypatch.setattr(job, "SILVER_HISTORY_PATH", (tmp_path / "silver").as_uri())
    monkeypatch.setattr(job, "VERTICES_PATH", (tmp_path / "vertices").as_uri())
    monkeypatch.setattr(job, "EDGES_PATH", (tmp_path / "edges").as_uri())
    return tmp_path / "vertices", tmp_path / "edges"


def test_check_and_reference_count_guard(spark, paths):
    with pytest.raises(ValueError, match="49000"):
        job.run_graph(spark, "publish")
    job.run_graph(spark, "check", expected_rows=13)
    assert not any(path.exists() for path in paths)


def test_publish_and_replay(spark, paths, capsys):
    job.run_graph(spark, "publish", expected_rows=13)
    assert [spark.read.parquet(p.as_uri()).count() for p in paths] == [26, 21]
    job.run_graph(spark, "replay", expected_rows=13)
    assert [spark.read.parquet(p.as_uri()).count() for p in paths] == [26, 21]
    assert "IDEMPOTENCE OK" in capsys.readouterr().out
    assert spark.read.parquet(job.SILVER_HISTORY_PATH).count() == 13


def test_existing_and_partial_graph_are_protected(spark, paths):
    vertices, edges = paths
    vertices.mkdir()
    marker = vertices / "marker.txt"
    marker.write_text("keep", encoding="utf-8")
    with pytest.raises(FileExistsError):
        job.run_graph(spark, "publish", expected_rows=13)
    with pytest.raises(FileNotFoundError):
        job.run_graph(spark, "replay", expected_rows=13)
    assert marker.read_text(encoding="utf-8") == "keep"
    assert not edges.exists()


def test_replay_rejects_different_content_at_same_count(spark, paths):
    df = spark.read.parquet(job.SILVER_HISTORY_PATH)
    vertices, edges = job.build_graph(df)
    vertices.write.parquet(job.VERTICES_PATH)
    altered = edges.withColumn("tx_count", F.col("tx_count") + 10)
    altered.write.parquet(job.EDGES_PATH)
    with pytest.raises(ValueError, match="edges: Parquet content mismatch"):
        job.run_graph(spark, "replay", expected_rows=13)
    assert spark.read.parquet(job.EDGES_PATH).filter(F.col("tx_count") <= 10).isEmpty()
