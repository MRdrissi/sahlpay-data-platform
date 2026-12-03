"""US-17 ST-17-04: late events against the 10-minute watermark.

Each scenario step is one file, processed as one micro-batch
(file source, maxFilesPerTrigger=1). No Kafka needed.
"""

import shutil
import tempfile
import unittest

from pathlib import Path

from pyspark.sql import SparkSession

from spark.batch.dataframe_loader import TRANSACTION_SCHEMA
from spark.streaming.us17_aggregations import aggregate_with_watermark
from spark.streaming.us17_late_events import (
    EXPECTED_DROPPED,
    EXPECTED_WINDOWS,
    STEPS,
    current_watermark,
    dropped_rows,
    emitted_windows,
    expected_totals,
    run_step,
    step_json_lines,
    watermark_string,
)


class TestUS17LateEvents(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US17-LateEvents-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def setUp(self):
        self.source = Path(tempfile.mkdtemp(prefix="us17-late-src-"))
        checkpoint = tempfile.mkdtemp(prefix="us17-late-ckpt-")
        self.addCleanup(shutil.rmtree, self.source, True)
        self.addCleanup(shutil.rmtree, checkpoint, True)

        stream = (
            self.spark.readStream
            .schema(TRANSACTION_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(self.source))
        )
        self.table = f"us17_late_{self._testMethodName}"
        self.query = (
            aggregate_with_watermark(stream)
            .writeStream
            .format("memory")
            .queryName(self.table)
            .outputMode("append")
            .option("checkpointLocation", checkpoint)
            .start()
        )
        self.addCleanup(self.query.stop)

    def play(self, index):
        step = STEPS[index]
        path = self.source / f"{index + 1:02d}.jsonl"
        path.write_text("\n".join(step_json_lines(step)) + "\n")
        run_step(self.query)

    def windows(self):
        return emitted_windows(self.spark.table(self.table).collect())

    def test_watermark_after_each_step(self):
        for index, step in enumerate(STEPS):
            self.play(index)
            self.assertEqual(
                current_watermark(self.query),
                watermark_string(step.expected_watermark),
                step.label,
            )

    def test_no_window_final_before_watermark_passes(self):
        self.play(0)

        # Watermark 09:52: [10:00-10:05) still open.
        self.assertEqual(self.windows(), {})

    def test_window_emitted_once_closed(self):
        self.play(0)
        self.play(1)

        # Watermark 10:06 > 10:05: first window is final.
        self.assertEqual(self.windows(), {"10:00": 2})

    def test_late_event_in_open_window_is_kept(self):
        for index in range(5):
            self.play(index)

        # The 10:08 event arrived after 10:16 but was counted.
        self.assertEqual(self.windows()["10:05"], 1)

    def test_too_late_event_is_dropped(self):
        for index in range(4):
            self.play(index)

        # 10:03 arrived after its window was emitted: ignored.
        self.assertEqual(self.windows(), {"10:00": 2})
        self.assertEqual(dropped_rows(self.query), EXPECTED_DROPPED)

    def test_final_result(self):
        for index in range(len(STEPS)):
            self.play(index)

        rows = self.spark.table(self.table).collect()

        self.assertEqual(emitted_windows(rows), EXPECTED_WINDOWS)
        self.assertEqual(
            {r["window_start"].strftime("%H:%M"): r["total_mad"]
             for r in rows},
            expected_totals(),
        )
        # Append mode: each final window appears exactly once,
        # and [10:30-10:35) is still open, so not emitted.
        self.assertEqual(len(rows), 3)
        self.assertEqual(dropped_rows(self.query), EXPECTED_DROPPED)


if __name__ == "__main__":
    unittest.main(verbosity=2)
