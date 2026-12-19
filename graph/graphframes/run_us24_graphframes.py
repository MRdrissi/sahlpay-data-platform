"""ST-24-04: run read-only GraphFrames checks on the US-23 reference graph."""

import os
import sys
from contextlib import ExitStack
from time import perf_counter
from pathlib import Path

import graphframes
from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.graph_contract import (
    EDGE_SCHEMA, EDGES_PATH, RELATION_TYPES, TRANSFERS_TO, VERTEX_SCHEMA, VERTICES_PATH,
)
from graph.graphframes.us24_cycles import find_transfer_cycles
from graph.graphframes.us24_degrees import compute_degrees, rank_collectors, rank_vertices
from graph.graphframes.us24_shared_devices import (
    find_shared_device_pairs, summarize_shared_devices,
)


DEVICE_ID = "D-FRAUD-SHARED-000"
CYCLE = ("W-88101", "W-88102", "W-88103")
COLLECTOR = "W-88999"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_degrees(graph, vertex_count, relation_counts):
    """Materialize all degree columns, including zeros for isolated vertices."""
    rows = []
    for relation in (None, *RELATION_TYPES):
        degrees = compute_degrees(graph, relation).cache()
        try:
            stats = degrees.agg(
                F.count("*").alias("n"),
                F.sum("in_degree").alias("incoming"),
                F.sum("out_degree").alias("outgoing"),
                F.sum("degree").alias("total"),
            ).first()
            n = relation_counts[relation] if relation else sum(relation_counts.values())
            require(
                (stats.n, stats.incoming, stats.outgoing, stats.total)
                == (vertex_count, n, n, 2 * n),
                f"Inconsistent degrees for {relation}: {stats}",
            )
            leader = rank_vertices(degrees, "in_degree").first()
            if relation == TRANSFERS_TO:
                require(leader.id == COLLECTOR, "Unexpected transfer leader")
            rows.append((relation or "ALL", stats, leader))
        finally:
            degrees.unpersist()
    return rows


def run_analyses(spark, vertices_path=VERTICES_PATH, edges_path=EDGES_PATH):
    """Validate the reference batch and report elapsed wall time including Spark actions."""
    sc = spark.sparkContext
    times = {}
    started = perf_counter()
    print(f"US-24 | {sc.master} | {sc.applicationId}", flush=True)
    print(f"Reading {vertices_path} and {edges_path}", flush=True)
    with ExitStack() as stack:
        def cached(df):
            stack.callback(df.unpersist)
            return df.cache()

        t = perf_counter()
        vertices = cached(spark.read.parquet(vertices_path))
        edges = cached(spark.read.parquet(edges_path))
        for frame, schema in ((vertices, VERTEX_SCHEMA), (edges, EDGE_SCHEMA)):
            require(frame.dtypes == [(f.name, f.dataType.simpleString()) for f in schema],
                    f"Unexpected US-23 schema: {frame.dtypes}")
        vertex_count = vertices.count()
        counts = {r.relation: r["count"] for r in edges.groupBy("relation").count().collect()}
        edge_count = sum(counts.values())
        require(set(counts) == set(RELATION_TYPES), f"Unexpected relations: {counts}")
        require((vertex_count, edge_count) == (20317, 37950),
                f"Expected US-23 reference graph, got {vertex_count} vertices and {edge_count} edges")
        graph = GraphFrame(vertices, edges)
        times["Load and cache"] = perf_counter() - t

        t = perf_counter()
        degree_rows = check_degrees(graph, vertex_count, counts)
        times["Degrees and rankings"] = perf_counter() - t

        t = perf_counter()
        leaders = rank_collectors(graph).limit(5).collect()
        require(leaders and leaders[0].id == COLLECTOR, "Collector missing from first place")
        first = leaders[0]
        require((first.in_degree, first.tx_count) == (40, 400),
                f"Unexpected reference collector: {first}")
        times["Collectors"] = perf_counter() - t

        print("\n[1/3] DEGREES AND COLLECTORS")
        print(f"Vertices={vertex_count}  Edges={edge_count}")
        print("Relation           SumIn  SumOut  Total   Top incoming (degree)")
        for name, stats, top in degree_rows:
            print(f"{name:17} {stats.incoming:6} {stats.outgoing:7} {stats.total:6}   "
                  f"{top.id} ({top.in_degree})")
        print("Wallet       Payers  Transfers    Total MAD    Mean MAD")
        for row in leaders:
            print(f"{row.id:12} {row.in_degree:6} {row.tx_count:10} "
                  f"{row.total_mad:12.2f} {row.average_mad:11.2f}")
        print("COLLECTOR OK", flush=True)

        t = perf_counter()
        pairs = find_shared_device_pairs(graph)
        devices = cached(summarize_shared_devices(pairs))
        device_count = devices.count()
        device = devices.filter(F.col("device_id") == DEVICE_ID).first()
        require(device is not None, f"Missing device {DEVICE_ID}")
        require(device.wallets == [f"W-{i}" for i in range(88001, 88017)]
                and device.wallet_count == 16 and device.pair_count == 120,
                f"Unexpected wallet set or pair count: {device}")
        times["Shared devices"] = perf_counter() - t

        t = perf_counter()
        cycles = cached(find_transfer_cycles(graph))
        cycle_count = cycles.count()
        matches = cycles.filter(
            (F.col("wallet_a") == CYCLE[0]) & (F.col("wallet_b") == CYCLE[1])
            & (F.col("wallet_c") == CYCLE[2])
        ).count()
        require(matches == 1, f"Expected the injected cycle once, found {matches}")
        sample = cycles.orderBy("wallet_a", "wallet_b", "wallet_c").limit(10).collect()
        times["Transfer cycles"] = perf_counter() - t

        print("\n[2/3] SHARED DEVICES AND DIRECTED CYCLES")
        print(f"Shared devices={device_count}")
        print(f"{DEVICE_ID} | wallets={device.wallet_count} | pairs={device.pair_count}")
        for i in range(0, len(device.wallets), 4):
            print("  " + "  ".join(device.wallets[i:i+4]))
        print(f"Cycles={cycle_count} | showing {len(sample)}")
        for row in sample:
            print("  " + " -> ".join((*row, row[0])))
        print("Injected cycle OK: " + " -> ".join((*CYCLE, CYCLE[0])), flush=True)

        elapsed = perf_counter() - started
        print("\n[3/3] US-24 SUMMARY")
        print(f"Application: {sc.applicationId}")
        print(f"Master: {sc.master} | Spark {spark.version} | GraphFrames {graphframes.__version__}")
        print(f"Vertices={vertex_count}  Edges={edge_count}")
        print(f"{first.id} | payers={first.in_degree} | transfers={first.tx_count} "
              f"| total={first.total_mad} | mean={first.average_mad} MAD")
        print(f"{DEVICE_ID} | wallets={device.wallet_count} | pairs={device.pair_count}")
        print(f"Cycles={cycle_count} | injected={matches}")
        for name, seconds in times.items():
            print(f"{name:24} {seconds:9.3f} s")
        print(f"{'Elapsed':24} {elapsed:9.3f} s")
        print("US-24 VALIDATION OK", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("SahlPay-US24-GraphFrames")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run_analyses(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
