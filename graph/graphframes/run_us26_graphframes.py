"""ST-26-02: measure GraphFrames on the US-26 subgraph and export results and timings."""

import argparse
import os
import sys
from pathlib import Path

import graphframes
from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

# spark-submit runs this file directly. Preserve Spark's own Python paths.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.us26_graphframes import (
    ENGINE, configure_checkpoint, measure, result_frame, timing_frame,
)
from graph.graphframes.us26_subgraph import (
    ALGORITHMS, PAGERANK_TOLERANCE, SUBGRAPH_EDGES, SUBGRAPH_VERTICES,
    fingerprint, fingerprint_line, result_path, timings_path,
)
from spark.batch.us13_benchmark import cache_and_count, check_resources, format_results


def _exists(spark, path):
    sc = spark.sparkContext
    target = sc._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(sc._jsc.hadoopConfiguration()).exists(target)


def _check(algorithm, frame, vertices, edges):
    """Sanity checks before export; ST-26-04 compares the engines."""
    stats = frame.agg(F.count("*").alias("n"), F.countDistinct("id").alias("ids")).first()
    if (stats.n, stats.ids) != (vertices, vertices):
        raise ValueError(f"{algorithm}: {stats.n} rows for {vertices} vertices")
    if algorithm == "degrees":
        total = frame.agg(F.sum("degree")).first()[0]
        if total != 2 * edges:
            raise ValueError(f"Sum of degrees {total} != 2 x {edges}")
        return f"sum(degree)={total}"
    if algorithm == "components":
        groups = frame.groupBy("component_id").agg(
            F.count("*").alias("size"), F.min("vid").alias("smallest"),
            F.max("component_size").alias("declared"),
        )
        if groups.filter("component_id <> smallest OR size <> declared").count():
            raise ValueError("Component id is not the smallest vid, or wrong size")
        sizes = [r.size for r in groups.orderBy(F.desc("size")).limit(3).collect()]
        return f"components={groups.count()} largest={sizes}"
    total = frame.agg(F.sum("pagerank")).first()[0]
    if abs(total - vertices) > 1e-6 * vertices or frame.filter("pagerank <= 0").count():
        raise ValueError(f"PageRank scores do not sum to {vertices}: {total}")
    top = frame.orderBy(F.desc("pagerank"), "id").first()
    return f"sum={total:.6f} top={top.id} ({top.pagerank:.6f})"


def run(spark, overwrite=False):
    sc = spark.sparkContext
    print(f"US-26 GraphFrames | {sc.master} | {sc.applicationId} | GraphFrames {graphframes.__version__}")
    print("Resources:", check_resources(spark))
    print("Checkpoint dir:", configure_checkpoint(spark))
    targets = [result_path(ENGINE, a) for a in ALGORITHMS] + [timings_path(ENGINE)]
    existing = [path for path in targets if _exists(spark, path)]
    if existing and not overwrite:
        raise FileExistsError(f"Already exported: {existing}. Use --overwrite to measure again.")

    vertices_df = spark.read.parquet(SUBGRAPH_VERTICES)
    edges_df = spark.read.parquet(SUBGRAPH_EDGES)
    vertices, edges = cache_and_count(vertices_df), cache_and_count(edges_df)
    print(fingerprint_line(fingerprint(vertices_df, edges_df)))
    graph = GraphFrame(vertices_df, edges_df)
    print(f"PageRank tolerance={PAGERANK_TOLERANCE} | warm-up + repetitions per algorithm (US-13)")

    results = []
    for algorithm in ALGORITHMS:
        sc.setJobGroup(f"us26-graphframes-{algorithm}", f"US-26 | GraphFrames | {algorithm}")
        print(f"Measuring {algorithm}...", flush=True)
        result = measure(graph, algorithm)
        results.append(result)
        frame = result_frame(spark, algorithm, result.result)
        print(f"  {algorithm}: {_check(algorithm, frame, vertices, edges)}")
        frame.write.mode("overwrite").parquet(result_path(ENGINE, algorithm))
    sc.setJobGroup("us26-graphframes-export", "US-26 | GraphFrames | export")

    timing = timing_frame(spark, results, vertices, edges)
    timing.write.mode("overwrite").parquet(timings_path(ENGINE))
    for algorithm in ALGORITHMS:
        saved = spark.read.parquet(result_path(ENGINE, algorithm))
        expected = result_frame(spark, algorithm, next(
            r.result for r in results if r.name == f"{ENGINE}.{algorithm}"))
        if not expected.exceptAll(saved).isEmpty() or not saved.exceptAll(expected).isEmpty():
            raise ValueError(f"{algorithm}: Parquet content mismatch")
    if spark.read.parquet(timings_path(ENGINE)).count() != timing.count():
        raise ValueError("Timing rows mismatch")

    print("\n===== ST-26-02 | GRAPHFRAMES TIMINGS (seconds) =====")
    print(format_results(results))
    print("Results:", ", ".join(result_path(ENGINE, a) for a in ALGORITHMS))
    print("Timings:", timings_path(ENGINE))
    print("US-26 GRAPHFRAMES OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--overwrite", action="store_true",
                        help="replace a previous GraphFrames export")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("SahlPay-US26-GraphFrames")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run(spark, args.overwrite)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
