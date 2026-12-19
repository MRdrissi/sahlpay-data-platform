"""ST-27-01: consistency of the anomaly rules, the sensitivity grid and the ground truth."""

import json
import unittest
from pathlib import Path

from graph.graphframes.us27_rules import (
    ANOMALY_TYPES, DEFAULT_RULES, GROUND_TRUTH, JUSTIFICATIONS, SENSITIVITY_GRID,
    AnomalyRules, derive_ground_truth,
)


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "us23"
EXPECTED = json.loads((FIXTURE / "expected_metrics.json").read_text(encoding="utf-8"))
VERTICES = {
    json.loads(line)["id"]
    for line in (FIXTURE / "vertices.jsonl").read_text(encoding="utf-8").splitlines() if line
}

try:  # The producer is mounted next to graph/ in the test command of the doc.
    from producer.domain.fraud import fraud_overrides
except ImportError:  # pragma: no cover - depends on the mounted folders
    fraud_overrides = None


class TestUS27Rules(unittest.TestCase):
    def test_every_threshold_is_justified(self):
        self.assertEqual(set(JUSTIFICATIONS), set(DEFAULT_RULES.as_dict()))
        self.assertTrue(all(len(text) > 30 for text in JUSTIFICATIONS.values()))

    def test_defaults_are_valid(self):
        self.assertIs(DEFAULT_RULES.validate(), DEFAULT_RULES)
        self.assertEqual(DEFAULT_RULES.as_dict(), {
            "min_wallets_per_device": 3, "min_distinct_payers": 3,
            "max_avg_amount_mad": 50.0, "cycle_length": 3, "min_cycle_transfers": 1,
        })

    def test_invalid_thresholds_are_rejected(self):
        for changes in ({"min_wallets_per_device": 1}, {"min_distinct_payers": 1},
                        {"max_avg_amount_mad": 0}, {"cycle_length": 4},
                        {"min_cycle_transfers": 0}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                DEFAULT_RULES.with_overrides(**changes)
        with self.assertRaisesRegex(ValueError, "Unknown"):
            DEFAULT_RULES.with_overrides(max_wallets=3)

    def test_overrides_return_a_new_rule_set(self):
        stricter = DEFAULT_RULES.with_overrides(min_wallets_per_device=5)
        self.assertEqual(stricter.min_wallets_per_device, 5)
        self.assertEqual(DEFAULT_RULES.min_wallets_per_device, 3)
        self.assertIsInstance(stricter, AnomalyRules)

    def test_sensitivity_grid(self):
        defaults = DEFAULT_RULES.as_dict()
        for name, values in SENSITIVITY_GRID.items():
            with self.subTest(threshold=name):
                self.assertIn(name, defaults)
                self.assertTrue(3 <= len(values) <= 5)
                self.assertEqual(list(values), sorted(set(values)))
                self.assertIn(defaults[name], values)
                for value in values:
                    DEFAULT_RULES.with_overrides(**{name: value})

    def test_ground_truth_shape(self):
        self.assertEqual(set(GROUND_TRUTH), set(ANOMALY_TYPES))
        sizes = {kind: len(truth["members"]) for kind, truth in GROUND_TRUTH.items()}
        self.assertEqual(sizes, {"shared_device": 16, "transfer_cycle": 3, "collector": 40})
        for truth in GROUND_TRUTH.values():
            self.assertEqual(len(set(truth["members"])), len(truth["members"]))

    @unittest.skipIf(fraud_overrides is None, "producer/ is not on the Python path")
    def test_ground_truth_matches_the_producer(self):
        self.assertEqual(derive_ground_truth(fraud_overrides), GROUND_TRUTH)

    def test_defaults_detect_the_fixture_scenarios(self):
        """The fixture holds a reduced copy of each scenario; defaults must keep it."""
        collector = EXPECTED["collector"]
        shared = EXPECTED["shared_device"]
        self.assertGreaterEqual(len(shared["wallets"]), DEFAULT_RULES.min_wallets_per_device)
        self.assertGreaterEqual(collector["payer_count"], DEFAULT_RULES.min_distinct_payers)
        self.assertLessEqual(collector["average_mad"], DEFAULT_RULES.max_avg_amount_mad)
        for truth in GROUND_TRUTH.values():
            self.assertIn(truth["entity_id"], VERTICES)


if __name__ == "__main__":
    unittest.main()
