"""ST-28-02. Export US-27 signals with the corresponding directed US-23 edges."""

import argparse
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.graph_analysis_contract import (
    ANALYSIS_EDGE_SCHEMA, GRAPH_ANALYSIS_PATH, GRAPH_ANALYSIS_SCHEMA,
    RULE_VERSION, read_graph_analysis, write_graph_analysis,
)
from graph.graphframes.graph_contract import (
    EDGES_PATH, TRANSFERS_TO, USES_DEVICE, VERTICES_PATH,
)
from graph.graphframes.us27_rules import COLLECTOR, SHARED_DEVICE, TRANSFER_CYCLE


# Acceptance baseline for the seed-42 history documented in ST-27-03.
REFERENCE_COUNTS = {COLLECTOR: 1, SHARED_DEVICE: 1, TRANSFER_CYCLE: 2}


def exists(spark, path):
    sc = spark.sparkContext
    target = sc._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(sc._jsc.hadoopConfiguration()).exists(target)


def load_sources(spark):
    from graph.graphframes.run_us27_detection import SIGNALS_PATH

    edges = spark.read.parquet(EDGES_PATH)
    print("Silver edges:", EDGES_PATH)
    if exists(spark, SIGNALS_PATH):
        print("US-27 signals:", SIGNALS_PATH)
        return spark.read.parquet(SIGNALS_PATH), edges

    # Another developer's local MinIO is not part of the Git repository.
    from graphframes import GraphFrame
    from graph.graphframes.us27_detection import detect_anomalies

    print("No published signals. Running US-27 on the Silver graph, read-only.")
    vertices = spark.read.parquet(VERTICES_PATH)
    return detect_anomalies(GraphFrame(vertices, edges)), edges


def resolve_edges(signal, index):
    """Use the actual arc direction. US-27 sorts members independently of the route."""
    kind, entity, members = signal.anomaly_type, signal.entity_id, signal.members
    if not members or members != sorted(set(members)):
        raise ValueError(f"Invalid US-27 members for {entity}")
    if kind in (COLLECTOR, SHARED_DEVICE):
        relation = USES_DEVICE if kind == SHARED_DEVICE else TRANSFERS_TO
        actual = sorted(src for src, dst, rel in index if dst == entity and rel == relation)
        if actual != members:
            raise ValueError(f"Silver and US-27 disagree on members for {entity}")
        return [index[src, entity, relation] for src in members]

    if kind != TRANSFER_CYCLE or len(members) != 3 or entity != members[0]:
        raise ValueError(f"Invalid triangle for {entity}")
    a, b, c = members
    matches = []
    for route in ((a, b, c, a), (a, c, b, a)):
        keys = [(u, v, TRANSFERS_TO) for u, v in zip(route, route[1:])]
        if all(key in index for key in keys):
            matches.append([index[key] for key in keys])
    if len(matches) != 1:
        raise ValueError(f"Missing or ambiguous cycle for {members}")
    return matches[0]


def build_snapshot(signals, edges, detected_at, expected):
    """Collect only the bounded reference signals and their candidate edges."""
    rows = signals.limit(sum(expected.values()) + 1).collect()
    counts = Counter(s.anomaly_type for s in rows)
    if counts != expected:
        raise ValueError(f"ST-27-03 count mismatch: expected {expected}, got {dict(counts)}")
    keys = {(s.anomaly_type, s.entity_id, tuple(s.members)) for s in rows}
    if len(keys) != len(rows):
        raise ValueError("Duplicate US-27 signal")

    devices = [s.entity_id for s in rows if s.anomaly_type == SHARED_DEVICE]
    collectors = [s.entity_id for s in rows if s.anomaly_type == COLLECTOR]
    wallets = [w for s in rows if s.anomaly_type == TRANSFER_CYCLE for w in s.members]
    candidates = edges.where(
        ((F.col("relation") == USES_DEVICE) & F.col("dst").isin(devices))
        | ((F.col("relation") == TRANSFERS_TO)
           & (F.col("dst").isin(collectors)
              | (F.col("src").isin(wallets) & F.col("dst").isin(wallets))))
    ).select(*ANALYSIS_EDGE_SCHEMA.fieldNames())
    index = {}
    for e in candidates.collect():
        key = (e.src, e.dst, e.relation)
        if key in index:
            raise ValueError(f"Duplicate Silver edge: {key}")
        index[key] = e

    data = [
        (s.anomaly_type, s.entity_id, s.members, resolve_edges(s, index),
         s.score, RULE_VERSION, detected_at)
        for s in rows
    ]
    return signals.sparkSession.createDataFrame(data, GRAPH_ANALYSIS_SCHEMA).coalesce(1)


def snapshot_rows(frame, limit):
    # Compare instants at microsecond precision, independent of driver timezone.
    return (frame.withColumn("detected_at", F.unix_micros("detected_at"))
            .orderBy("anomaly_type", "entity_id", "members").limit(limit + 1).collect())


def verify_output(spark, path, expected_rows, counts):
    output = read_graph_analysis(spark, path)
    files = output.inputFiles()
    partitions = {p.rsplit("/", 2)[-2] for p in files}
    if (not files or not all(p.endswith(".parquet") for p in files)
            or partitions != {f"anomaly_type={k}" for k in counts}):
        raise ValueError(f"Unexpected Parquet layout: {partitions}")
    actual = snapshot_rows(output, len(expected_rows))
    if actual != expected_rows or Counter(r.anomaly_type for r in actual) != counts:
        raise ValueError("Gold read-back mismatch")
    print(f"Rows={len(actual)} | Columns={len(output.columns)} | Partitions={len(partitions)}")
    print("Read-back OK | exact schema types and all seven values per row")


def run(spark, action, path=GRAPH_ANALYSIS_PATH, *, sources=None, expected=REFERENCE_COUNTS):
    if action not in ("check", "publish", "replay"):
        raise ValueError("Unknown action")
    print(f"===== ST-28-02 | {action.upper()} =====")
    print("Master:", spark.sparkContext.master, "| Application:", spark.sparkContext.applicationId)
    print("Destination:", path)
    present = exists(spark, path)
    print("Target exists:", present)
    if action == "publish" and present:
        raise FileExistsError("Gold already exists. Use replay for an identical snapshot.")
    if action == "replay" and not present:
        raise FileNotFoundError("Publish a first snapshot before replay.")

    signals, edges = load_sources(spark) if sources is None else sources
    # US-27 has no detection timestamp. Record first observation by this export.
    instant = datetime.now(timezone.utc)
    previous = None
    if action == "replay":
        previous = snapshot_rows(read_graph_analysis(spark, path), sum(expected.values()))
        stamps = {r.detected_at for r in previous}
        if len(stamps) != 1 or None in stamps:
            raise ValueError("Inconsistent previous snapshot timestamps")
        seconds, micros = divmod(stamps.pop(), 1_000_000)
        instant = datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=micros)

    frame = build_snapshot(signals, edges, instant, expected)
    rows = snapshot_rows(frame, sum(expected.values()))
    print("Detected at (UTC):", instant.isoformat())
    for r in rows:
        print(f"{r.anomaly_type:15} {r.entity_id:19} members={len(r.members):2} "
              f"edges={len(r.edges):2} score={r.score:.2f}")
        if r.anomaly_type == TRANSFER_CYCLE:
            print("  " + " -> ".join([r.entity_id] + [e.dst for e in r.edges]))
    print("ST-27-03 counts OK:", dict(Counter(r.anomaly_type for r in rows)))
    if action == "check":
        print("US-28 CHECK OK | no writes")
        return
    if previous is not None and previous != rows:
        raise ValueError("Snapshot changed. Replay refused before overwrite.")
    write_graph_analysis(frame, path)
    spark.catalog.refreshByPath(path)
    verify_output(spark, path, rows, expected)
    if action == "replay":
        print("IDEMPOTENCE OK | same content including detected_at")
    print(f"US-28 {action.upper()} OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("check", "publish", "replay"), default="check")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("SahlPay-US28-" + args.action)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        run(spark, args.action)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
