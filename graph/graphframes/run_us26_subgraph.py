"""ST-26-01: check, publish or fingerprint the US-26 common subgraph on the cluster."""

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# spark-submit runs this file directly. Preserve Spark's own Python paths.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.graph_contract import EDGES_PATH, VERTICES_PATH
from graph.graphframes.us26_subgraph import (
    HOPS, SAMPLE_MODULO, SEED_IDS, SUBGRAPH_EDGES, SUBGRAPH_ROOT, SUBGRAPH_VERTICES,
    extract_subgraph, fingerprint, fingerprint_line,
)


def _exists(spark, path):
    sc = spark.sparkContext
    target = sc._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(sc._jsc.hadoopConfiguration()).exists(target)


def _describe(vertices, edges):
    types = {r.vertex_type: r["count"] for r in vertices.groupBy("vertex_type").count().collect()}
    relations = {r.relation: r["count"] for r in edges.groupBy("relation").count().collect()}
    print("Vertex types:", dict(sorted(types.items())))
    print("Relations   :", dict(sorted(relations.items())))
    seeds = {r.id for r in vertices.filter(F.col("id").isin(list(SEED_IDS))).collect()}
    if seeds != set(SEED_IDS):
        raise ValueError(f"Seeds missing from the subgraph: {set(SEED_IDS) - seeds}")
    print("Seeds kept  :", ", ".join(SEED_IDS))


def _same_rows(name, expected, actual):
    if actual.dtypes != expected.dtypes:
        raise ValueError(f"{name}: Parquet schema mismatch {actual.dtypes}")
    if not expected.exceptAll(actual).isEmpty() or not actual.exceptAll(expected).isEmpty():
        raise ValueError(f"{name}: Parquet content mismatch")
    print(f"  {name}: exact match after read-back")


def run(spark, action):
    print(f"US-26 subgraph | {action} | {spark.sparkContext.master} | {spark.sparkContext.applicationId}")
    print(f"Rule: {HOPS} hops around {len(SEED_IDS)} seeds + wallets with pmod(vid, {SAMPLE_MODULO}) = 0")

    if action == "verify":
        vertices = spark.read.parquet(SUBGRAPH_VERTICES)
        edges = spark.read.parquet(SUBGRAPH_EDGES)
        print("Source:", SUBGRAPH_ROOT)
        _describe(vertices, edges)
        print(fingerprint_line(fingerprint(vertices, edges)))
        print("US-26 VERIFY OK")
        return

    print("Source:", VERTICES_PATH, "and", EDGES_PATH)
    graph_vertices = spark.read.parquet(VERTICES_PATH)
    graph_edges = spark.read.parquet(EDGES_PATH)
    print(f"Full graph: vertices={graph_vertices.count()} edges={graph_edges.count()}")
    vertices, edges = extract_subgraph(graph_vertices, graph_edges)
    vertices, edges = vertices.cache(), edges.cache()
    _describe(vertices, edges)
    values = fingerprint(vertices, edges)
    print(fingerprint_line(values))

    present = _exists(spark, SUBGRAPH_VERTICES) or _exists(spark, SUBGRAPH_EDGES)
    print(f"Target: {SUBGRAPH_ROOT} exists={present}")
    if action == "check":
        print("US-26 CHECK OK | no writes")
        return
    if present:
        raise FileExistsError("Subgraph already published. Use verify, or delete it on purpose first.")

    for frame, path in ((vertices, SUBGRAPH_VERTICES), (edges, SUBGRAPH_EDGES)):
        print("Writing", path, flush=True)
        frame.write.mode("errorifexists").parquet(path)
    print("After write:")
    stored_vertices = spark.read.parquet(SUBGRAPH_VERTICES)
    stored_edges = spark.read.parquet(SUBGRAPH_EDGES)
    _same_rows("vertices", vertices, stored_vertices)
    _same_rows("edges", edges, stored_edges)
    if fingerprint(stored_vertices, stored_edges) != values:
        raise ValueError("Fingerprint changed after read-back")
    print("US-26 PUBLISH OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("check", "publish", "verify"), default="check")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName(f"SahlPay-US26-subgraph-{args.action}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run(spark, args.action)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
