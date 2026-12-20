"""ST-26-04: compare the GraphFrames and GraphX exports in MinIO and summarise timings."""

import argparse
import os
import statistics
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# spark-submit runs this file directly. Preserve Spark's own Python paths.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.us26_compare import (
    PAGERANK_MAX_DIFF, compare_all, format_summary, timing_summary,
)
from graph.graphframes.us26_subgraph import (
    ALGORITHMS, COMPARISON_ROOT, ENGINES, SUBGRAPH_EDGES, SUBGRAPH_VERTICES,
    fingerprint, fingerprint_line, result_path, timings_path,
)

SUMMARY_PATH = COMPARISON_ROOT + "summary/"


def show(spark, engine):
    """Print a measurement already stored in MinIO, without measuring again."""
    timings = spark.read.parquet(timings_path(engine))
    first = timings.first()
    print(f"===== ST-26-0{2 if engine == 'graphframes' else 3} | {engine.upper()} | STORED MEASUREMENT =====")
    print(f"Measured by application {first.application_id} on "
          f"vertices={first.vertices} edges={first.edges}")
    print(f"Results: {', '.join(result_path(engine, a) for a in ALGORITHMS)}")
    for algorithm in ALGORITHMS:
        rows = spark.read.parquet(result_path(engine, algorithm))
        if algorithm == "degrees":
            detail = f"sum(degree)={rows.agg(F.sum('degree')).first()[0]}"
        elif algorithm == "components":
            sizes = rows.groupBy("component_id").count().orderBy(F.desc("count"))
            largest = [r["count"] for r in sizes.limit(3).collect()]
            detail = f"components={sizes.count()} largest={largest}"
        else:
            top = rows.orderBy(F.desc("pagerank"), "id").first()
            total = rows.agg(F.sum("pagerank")).first()[0]
            detail = f"sum={total:.6f} top={top.id} ({top.pagerank:.6f})"
        print(f"  {algorithm}: {detail}")
    print(f"\n{'Approach':<24} | {'Median (s)':>11} | {'Min (s)':>8} | {'Max (s)':>8} | {'Runs':>7}")
    print("-" * 70)
    runs = {}
    for row in timings.collect():
        runs.setdefault(row.algorithm, []).append(row.seconds)
    for algorithm, seconds in sorted(runs.items(), key=lambda item: statistics.median(item[1])):
        print(f"{engine + '.' + algorithm:<24} | {statistics.median(seconds):>11.3f} | "
              f"{min(seconds):>8.3f} | {max(seconds):>8.3f} | {len(seconds):>7}")
    print(f"Timings: {timings_path(engine)}")
    print("US-26 SHOW OK")


def run(spark):
    sc = spark.sparkContext
    print(f"US-26 compare | {sc.master} | {sc.applicationId}")
    vertices = spark.read.parquet(SUBGRAPH_VERTICES)
    edges = spark.read.parquet(SUBGRAPH_EDGES)
    print(fingerprint_line(fingerprint(vertices, edges)))
    n, m = vertices.count(), edges.count()

    exports = {
        engine: {a: spark.read.parquet(result_path(engine, a)).cache() for a in ALGORITHMS}
        for engine in ENGINES
    }
    timings = spark.read.parquet(*[timings_path(engine) for engine in ENGINES]).cache()
    sizes = {(r.engine, r.vertices, r.edges) for r in timings.select("engine", "vertices", "edges").distinct().collect()}
    if sizes != {(engine, n, m) for engine in ENGINES}:
        raise ValueError(f"Timings were not measured on this subgraph: {sizes}")

    print("\n===== ST-26-04 | EQUIVALENCE (GraphFrames vs GraphX) =====")
    checks = compare_all(exports)
    for check in checks:
        status = "OK" if check.ok and check.vertices == n else "FAILED"
        print(f"{check.algorithm:<11} | vertices={check.vertices} | mismatches={check.mismatches}"
              f" | {check.detail} | {status}")
    if not all(c.ok and c.vertices == n for c in checks):
        raise AssertionError("GraphFrames and GraphX results differ")
    print(f"PageRank tolerance for equivalence: {PAGERANK_MAX_DIFF:.0e}")
    print("US-26 EQUIVALENCE OK")

    summary = timing_summary(timings)
    print("\n===== ST-26-04 | MEDIAN DURATIONS (US-13 protocol, 4 cores, 1g) =====")
    print(format_summary(summary))
    spark.createDataFrame(summary).select(
        "algorithm", "graphframes_median", "graphx_median", "ratio",
        "graphframes_runs", "graphx_runs",
    ).coalesce(1).write.mode("overwrite").parquet(SUMMARY_PATH)
    print("Summary:", SUMMARY_PATH)
    print("US-26 COMPARE OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--show", choices=ENGINES, help="print a stored measurement only")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("SahlPay-US26-Compare")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        if args.show:
            show(spark, args.show)
        else:
            run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
