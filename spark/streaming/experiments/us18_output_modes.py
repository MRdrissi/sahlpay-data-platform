"""US-18: Deterministic Structured Streaming output mode experiments."""

import json
import os
import tempfile
import time

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)


INPUT_SCHEMA = StructType([
    StructField("tx_id", StringType(), False),
    StructField("city", StringType(), False),
])


INPUT_BATCHES = (
    (
        ("TX-001", "Rabat"),
        ("TX-002", "Fes"),
    ),
    (
        ("TX-003", "Rabat"),
        ("TX-004", "Tanger"),
    ),
    (
        ("TX-005", "Fes"),
        ("TX-006", "Rabat"),
    ),
)


SUPPORTED_MODES = ("append", "update", "complete")


def prepare_input_files(source_path: Path):
    """Create three ordered JSON files, one per micro-batch."""

    source_path.mkdir(parents=True, exist_ok=False)

    base_time = int(time.time()) - 60

    for batch_id, events in enumerate(INPUT_BATCHES):
        file_path = source_path / f"batch-{batch_id}.json"

        with file_path.open("w", encoding="utf-8") as file:
            for tx_id, city in events:
                event = {
                    "tx_id": tx_id,
                    "city": city,
                }

                file.write(json.dumps(event) + "\n")

        # Explicit modification times guarantee file order.
        modification_time = base_time + batch_id * 10

        os.utime(
            file_path,
            (modification_time, modification_time),
        )


def run_output_mode(
        spark: SparkSession,
        output_mode: str,
) -> dict:
    """Execute an isolated experiment and capture each batch."""

    if output_mode not in SUPPORTED_MODES:
        raise ValueError(
            f"Unsupported output mode: {output_mode}"
        )

    with tempfile.TemporaryDirectory(
            prefix=f"sahlpay-us18-{output_mode}-"
    ) as temp_dir:

        root = Path(temp_dir)

        source_path = root / "source"
        checkpoint_path = root / "checkpoint"

        prepare_input_files(source_path)

        streaming_df = (
            spark.readStream
            .schema(INPUT_SCHEMA)
            .option("mode", "FAILFAST")
            .option("maxFilesPerTrigger", 1)
            .option("latestFirst", "false")
            .json(source_path.as_uri())
        )

        if not streaming_df.isStreaming:
            raise RuntimeError(
                "Expected a streaming DataFrame."
            )

        if output_mode == "append":
            result_df = streaming_df.select(
                "tx_id",
                "city",
            )
        else:
            result_df = (
                streaming_df.groupBy("city").count()
            )

        output_batches = {}

        def capture_batch(batch_df, batch_id):
            """Collect the rows emitted by Spark."""

            if batch_id in output_batches:
                raise RuntimeError(
                    f"Unexpected repeated batch: {batch_id}"
                )

            rows = sorted(
                tuple(row)
                for row in batch_df.collect()
            )

            output_batches[int(batch_id)] = rows

        query = (
            result_df.writeStream
            .outputMode(output_mode)
            .foreachBatch(capture_batch)
            .option(
                "checkpointLocation",
                checkpoint_path.as_uri(),
            )
            .trigger(availableNow=True)
            .start()
        )

        try:
            if not query.awaitTermination(180):
                raise TimeoutError(
                    f"{output_mode} query did not terminate."
                )

            progress = {
                int(item["batchId"]): int(item["numInputRows"])
                for item in query.recentProgress
                if item["numInputRows"] > 0
            }

            return {
                "mode": output_mode,
                "columns": result_df.columns,
                "batches": dict(sorted(output_batches.items())),
                "input_rows": dict(sorted(progress.items())),
                "terminated": not query.isActive,
            }

        finally:
            if query.isActive:
                query.stop()


def display_results(result: dict):
    """Display actual Spark output for documentation."""

    mode = result["mode"].upper()
    columns = result["columns"]

    print(
        f"\n===== OUTPUT MODE: {mode} =====",
        flush=True,
    )

    for batch_id, rows in result["batches"].items():

        input_count = result["input_rows"].get(
            batch_id, 0
        )

        print(
            f"\nMicro-batch {batch_id}",
            flush=True,
        )

        print(f"Input rows: {input_count}")
        print(f"Output rows: {len(rows)}")

        print(" | ".join(columns))
        print("-" * 35)

        for row in rows:
            print(" | ".join(map(str, row)))

    print("\n===== SUMMARY =====")
    print(f"Mode: {mode}")
    print(f"Micro-batches: {len(result['input_rows'])}")

    print(
        "Total input rows:",
        sum(result["input_rows"].values()),
    )

    print(
        "Total emitted rows:",
        sum(
            len(rows)
            for rows in result["batches"].values()
        ),
    )

    print(
        "Query terminated:",
        result["terminated"],
        flush=True,
    )
