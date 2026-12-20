"""ST-27-03: detect anomalies on the full graph, evaluate them and export for US-28."""

import argparse
import os
import sys
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import SparkSession

# spark-submit runs this file directly. Preserve Spark's own Python paths.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from graph.graphframes.graph_contract import EDGES_PATH, VERTICES_PATH
from graph.graphframes.us27_detection import SIGNAL_SCHEMA, apply_rules, detector_outputs
from graph.graphframes.us27_evaluation import (
    EVALUATION_DDL, SENSITIVITY_DDL, evaluate, format_evaluation, format_sensitivity,
    present_members, sensitivity,
)
from graph.graphframes.us27_rules import DEFAULT_RULES

ANOMALIES_ROOT = "s3a://lake/gold/graph_anomalies/"
SIGNALS_PATH = ANOMALIES_ROOT + "signals/"
EVALUATION_PATH = ANOMALIES_ROOT + "evaluation/"
SENSITIVITY_PATH = ANOMALIES_ROOT + "sensitivity/"
CHECKPOINT_DIR = "s3a://lake/_checkpoints/us27/"


def _exists(spark, path):
    sc = spark.sparkContext
    target = sc._jvm.org.apache.hadoop.fs.Path(path)
    return target.getFileSystem(sc._jsc.hadoopConfiguration()).exists(target)


def run(spark, action, overwrite=False):
    sc = spark.sparkContext
    print(f"US-27 detection | {action} | {sc.master} | {sc.applicationId}")
    print("Rules:", DEFAULT_RULES.as_dict())
    targets = (SIGNALS_PATH, EVALUATION_PATH, SENSITIVITY_PATH)
    existing = [p for p in targets if _exists(spark, p)]
    print("Targets exist:", existing or "none")
    if action == "publish" and existing and not overwrite:
        raise FileExistsError("Already published. Use -Overwrite to replace.")

    vertices = spark.read.parquet(VERTICES_PATH)
    edges = spark.read.parquet(EDGES_PATH)
    print(f"Source: {VERTICES_PATH} ({vertices.count()} vertices), {EDGES_PATH} ({edges.count()} edges)")
    present = present_members(vertices)

    sc.setJobGroup("us27-detectors", "US-27 | US-24 detectors")
    outputs = detector_outputs(GraphFrame(vertices, edges), cache=True)
    sc.setJobGroup("us27-rules", "US-27 | default rules")
    signals = apply_rules(*outputs, DEFAULT_RULES).cache()
    rows = signals.collect()

    print("\n===== ST-27-03 | SIGNALS (default rules) =====")
    for r in rows:
        print(f"{r.anomaly_type:<15} | {r.entity_id:<19} | {len(r.members):>3} members | "
              f"score {r.score:>6.2f} | {r.evidence}")

    results = evaluate(rows, present)
    print("\n===== ST-27-03 | RECALL AND ESTIMATED FALSE POSITIVES =====")
    print(format_evaluation(results))
    missed = [r["anomaly_type"] for r in results if r["member_recall"] < 1.0]
    print("Recall 100 % on the three scenarios" if not missed else f"Recall below 100 %: {missed}")

    sc.setJobGroup("us27-sensitivity", "US-27 | sensitivity grid")
    curve = sensitivity(outputs, present)
    print("\n===== ST-27-03 | SENSITIVITY (one threshold changed at a time) =====")
    print(format_sensitivity(curve))
    sc.setJobGroup("us27-export", "US-27 | export")

    if action == "check":
        print("US-27 CHECK OK | no writes")
        return

    evaluation = spark.createDataFrame(results, EVALUATION_DDL)
    curve_frame = spark.createDataFrame(curve, SENSITIVITY_DDL)
    for frame, path in ((signals, SIGNALS_PATH), (evaluation, EVALUATION_PATH),
                        (curve_frame, SENSITIVITY_PATH)):
        print("Writing", path, flush=True)
        frame.coalesce(1).write.mode("overwrite").parquet(path)
    stored = spark.read.parquet(SIGNALS_PATH)
    if stored.schema.fieldNames() != SIGNAL_SCHEMA.fieldNames() or stored.count() != len(rows):
        raise ValueError("Signals mismatch after read-back")
    if (spark.read.parquet(EVALUATION_PATH).count() != len(results)
            or spark.read.parquet(SENSITIVITY_PATH).count() != len(curve)):
        raise ValueError("Evaluation or sensitivity mismatch after read-back")
    print(f"After write: signals={len(rows)} evaluation={len(results)} sensitivity={len(curve)} rows")
    print("US-27 PUBLISH OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("check", "publish"), default="check")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName(f"SahlPay-US27-detection-{args.action}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)
        run(spark, args.action, args.overwrite)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
