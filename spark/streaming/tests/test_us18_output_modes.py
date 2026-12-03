"""US-18: Validate append, update and complete output modes."""

import unittest

from pyspark.sql import SparkSession

from spark.streaming.experiments.us18_output_modes import (
    run_output_mode,
    display_results,
)


class TestUS18OutputModes(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US18-OutputModes-Tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)

        cls.spark.sparkContext.setLogLevel("ERROR")

    def assert_common_properties(
            self,
            result,
            mode,
            expected_columns,
    ):

        self.assertEqual(
            result["mode"],
            mode,
        )

        self.assertEqual(
            result["columns"],
            expected_columns,
        )

        self.assertTrue(
            result["terminated"]
        )

        self.assertEqual(
            list(result["batches"]),
            [0, 1, 2],
        )

        self.assertEqual(
            result["input_rows"],
            {
                0: 2,
                1: 2,
                2: 2,
            },
        )

        self.assertEqual(
            sum(result["input_rows"].values()),
            6,
        )

    def test_append_mode(self):

        result = run_output_mode(
            self.spark,
            "append",
        )

        display_results(result)

        self.assert_common_properties(
            result,
            "append",
            ["tx_id", "city"],
        )

        expected = {
            0: [
                ("TX-001", "Rabat"),
                ("TX-002", "Fes"),
            ],
            1: [
                ("TX-003", "Rabat"),
                ("TX-004", "Tanger"),
            ],
            2: [
                ("TX-005", "Fes"),
                ("TX-006", "Rabat"),
            ],
        }

        self.assertEqual(
            result["batches"],
            expected,
        )

        self.assertEqual(
            sum(
                len(rows)
                for rows in result["batches"].values()
            ),
            6,
        )

        print("\nAPPEND VALIDATION PASSED", flush=True)

    def test_update_mode(self):

        result = run_output_mode(
            self.spark,
            "update",
        )

        display_results(result)

        self.assert_common_properties(
            result,
            "update",
            ["city", "count"],
        )

        expected = {
            0: [
                ("Fes", 1),
                ("Rabat", 1),
            ],
            1: [
                ("Rabat", 2),
                ("Tanger", 1),
            ],
            2: [
                ("Fes", 2),
                ("Rabat", 3),
            ],
        }

        self.assertEqual(
            result["batches"],
            expected,
        )

        self.assertEqual(
            sum(
                len(rows)
                for rows in result["batches"].values()
            ),
            6,
        )

        # Fes was not updated in batch 1.
        self.assertNotIn(
            ("Fes", 1),
            result["batches"][1],
        )

        # Tanger was not updated in batch 2.
        self.assertNotIn(
            ("Tanger", 1),
            result["batches"][2],
        )

        print("\nUPDATE VALIDATION PASSED", flush=True)

    def test_complete_mode(self):

        result = run_output_mode(
            self.spark,
            "complete",
        )

        display_results(result)

        self.assert_common_properties(
            result,
            "complete",
            ["city", "count"],
        )

        expected = {
            0: [
                ("Fes", 1),
                ("Rabat", 1),
            ],
            1: [
                ("Fes", 1),
                ("Rabat", 2),
                ("Tanger", 1),
            ],
            2: [
                ("Fes", 2),
                ("Rabat", 3),
                ("Tanger", 1),
            ],
        }

        self.assertEqual(
            result["batches"],
            expected,
        )

        self.assertEqual(
            sum(
                len(rows)
                for rows in result["batches"].values()
            ),
            8,
        )

        self.assertIn(
            ("Fes", 1),
            result["batches"][1],
        )

        self.assertIn(
            ("Tanger", 1),
            result["batches"][2],
        )

        print("\nCOMPLETE VALIDATION PASSED", flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
