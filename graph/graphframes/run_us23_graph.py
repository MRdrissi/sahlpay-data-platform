"""ST-23-03: check, publish and replay the US-23 graph from batch Silver."""

import argparse
import os
import sys
from contextlib import ExitStack
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# spark-submit runs this file directly. Preserve Spark's own Python paths.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.graph_builder import build_graph
from graph.graphframes.graph_contract import (
    DEVICE, EDGE_SCHEMA, EDGES_PATH, MONEY_FLOW_STATUS, PAYS_MERCHANT,
    SILVER_HISTORY_PATH, TRANSFERS_TO, USES_DEVICE, VERTEX_SCHEMA,
    VERTICES_PATH, WALLET,
)

REFERENCE_ROWS = 49_000
REQUIRED_IDS = {
    "D-FRAUD-SHARED-000": DEVICE,
    "W-88101": WALLET, "W-88102": WALLET, "W-88103": WALLET,
    "W-88999": WALLET,
}


def _exists(spark, path):
    sc = spark.sparkContext
    target = sc._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(sc._jsc.hadoopConfiguration()).exists(target)


def _check_source(silver, expected_rows):
    counts = silver.agg(
        F.count("*").alias("events"),
        F.countDistinct("tx_id", "status").alias("pairs"),
    ).first()
    print(f"Silver rows={counts.events} distinct pairs={counts.pairs}")
    if counts.events != expected_rows or counts.events != counts.pairs:
        raise ValueError(f"Expected {expected_rows} unique Silver (tx_id, status) pairs")


def _check_graph(silver, vertices, edges):
    for frame, schema in ((vertices, VERTEX_SCHEMA), (edges, EDGE_SCHEMA)):
        if frame.dtypes != [(f.name, f.dataType.simpleString()) for f in schema]:
            raise ValueError(f"Graph schema mismatch: {frame.dtypes}")

    found = {
        r.id: r.vertex_type
        for r in vertices.filter(F.col("id").isin(list(REQUIRED_IDS))).collect()
    }
    if found != REQUIRED_IDS:
        raise ValueError(f"Missing or mistyped vertices: {REQUIRED_IDS.items() - found.items()}")

    # The number of aggregated edges need not equal the number of events.
    # Reconcile counts and money with the two completed Silver payment types.
    payments = (
        silver.filter(F.col("status") == MONEY_FLOW_STATUS)
        .groupBy("type").agg(F.count("*").alias("n"), F.sum("amount_mad").alias("mad"))
    )
    expected = {USES_DEVICE: (silver.count(), 0)}
    for row in payments.collect():
        relation = {"P2P": TRANSFERS_TO, "P2M": PAYS_MERCHANT}[row.type]
        expected[relation] = (row.n, row.mad)
    grouped = edges.groupBy("relation").agg(
        F.count("*").alias("rows"), F.sum("tx_count").alias("n"),
        F.sum("total_mad").alias("mad"),
    ).collect()
    if {r.relation: (r.n, r.mad) for r in grouped} != expected:
        raise ValueError("Graph totals disagree with Silver")

    types = {r.vertex_type: r["count"] for r in vertices.groupBy("vertex_type").count().collect()}
    print("Required IDs OK:", ", ".join(sorted(found)))
    print("Vertices:", sum(types.values()), dict(sorted(types.items())))
    print("Edges:", sum(r.rows for r in grouped))
    for row in sorted(grouped, key=lambda r: r.relation):
        print(f"  {row.relation}: edges={row.rows} events={row.n} MAD={row.mad}")


def _compare(spark, tables):
    """Read committed Parquet and verify both multiset differences."""
    for name, expected, path in tables:
        actual = spark.read.parquet(path)
        if actual.dtypes != expected.dtypes:
            raise ValueError(f"{name}: Parquet schema mismatch")
        if not expected.exceptAll(actual).isEmpty() or not actual.exceptAll(expected).isEmpty():
            raise ValueError(f"{name}: Parquet content mismatch")
        print(f"  {name}: {actual.count()} rows, exact match")


def run_graph(spark, action="check", *, expected_rows=REFERENCE_ROWS):
    """Use a single writer. Each Parquet overwrite is independent."""
    if action not in ("check", "publish", "replay"):
        raise ValueError("Unknown graph action")
    print(f"US-23 | {action} | {spark.sparkContext.master} | {spark.sparkContext.applicationId}")
    print("Source:", SILVER_HISTORY_PATH)
    with ExitStack() as stack:
        silver = spark.read.parquet(SILVER_HISTORY_PATH).cache()
        stack.callback(silver.unpersist)
        _check_source(silver, expected_rows)
        vertices, edges = build_graph(silver)
        tables = [("vertices", vertices, VERTICES_PATH), ("edges", edges, EDGES_PATH)]
        for _, frame, _ in tables:
            frame.cache()
            stack.callback(frame.unpersist)
        _check_graph(silver, vertices, edges)

        present = {name: _exists(spark, path) for name, _, path in tables}
        for name, _, path in tables:
            print(f"{name}: {path} exists={present[name]}")
        if action == "check":
            print("CHECK OK | no writes")
            return
        if action == "publish" and any(present.values()):
            raise FileExistsError("Existing graph output. Use replay only for a matching graph.")
        if action == "replay":
            if not all(present.values()):
                raise FileNotFoundError("Replay requires both published tables")
            print("Before replay:")
            _compare(spark, tables)

        for name, frame, path in tables:
            print(f"Writing {name} to {path}", flush=True)
            frame.write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(path)
        print("After write:")
        _compare(spark, tables)
        print("IDEMPOTENCE OK" if action == "replay" else "PUBLISH OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("check", "publish", "replay"), default="check")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName(f"SahlPay-US23-{args.action}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run_graph(spark, args.action)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
