"""ST-28-03. Test the documented fixture without Spark or external packages."""

import json
import re
import unittest
from copy import deepcopy
from decimal import Decimal
from pathlib import Path

from graph.graphframes.us28_mermaid import render_mermaid


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "graph/fixtures/us28/graph_analysis.json"
GUIDE = ROOT / "docs/epics/epic-06/us-28-subgraphs.md"


class TestMermaid(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rows = json.loads(FIXTURE.read_text(encoding="utf-8"), parse_float=Decimal)
        cls.rows = {r["anomaly_type"]: r for r in rows}
        cls.expected = re.findall(r"^```mermaid\n(.*?)\n```$", GUIDE.read_text(encoding="utf-8"),
                                  re.MULTILINE | re.DOTALL)
        if len(cls.expected) != 3:
            raise AssertionError("Expected exactly three reference diagrams")

    def test_shared_device(self):
        actual = render_mermaid(self.rows["shared_device"])
        self.assertEqual(actual, self.expected[0])
        self.assertNotIn("MAD", actual)

    def test_collector(self):
        self.assertEqual(render_mermaid(self.rows["collector"]), self.expected[1])

    def test_cycle(self):
        self.assertEqual(render_mermaid(self.rows["transfer_cycle"]), self.expected[2])

    def test_order_and_input_stability(self):
        for original in self.rows.values():
            row = deepcopy(original)
            row["members"].reverse()
            row["edges"].reverse()
            before = deepcopy(row)
            self.assertEqual(render_mermaid(row), render_mermaid(original))
            self.assertEqual(row, before)

    def test_node_limit_includes_centre(self):
        for kind in ("shared_device", "collector"):
            text = render_mermaid(self.rows[kind], max_nodes=2)
            self.assertEqual(text.count("-->"), 1)
            self.assertEqual(text.count(":::"), 2)
            self.assertIn("1/3 affichés", text)
        self.assertIn("W-88202", text)
        self.assertNotIn("W-88201", text)

    def test_count_then_amount_then_id(self):
        row = deepcopy(self.rows["collector"])
        row["edges"][0].update(tx_count=2, total_mad=Decimal("1234.05"))
        row["edges"][1].update(tx_count=2, total_mad=Decimal("1234.05"))
        text = render_mermaid(row, max_nodes=2)
        self.assertIn("W-88200", text)
        self.assertIn("2 tx · 1 234,05 MAD", text)

    def test_no_truncated_triangle(self):
        for limit in (0, 1, 2, True, 3.5):
            with self.assertRaises(ValueError):
                render_mermaid(self.rows["transfer_cycle"], limit)
        self.assertEqual(render_mermaid(self.rows["transfer_cycle"], 3), self.expected[2])

    def test_opposite_cycle_follows_edges(self):
        row = deepcopy(self.rows["transfer_cycle"])
        for e in row["edges"]:
            e["src"], e["dst"] = e["dst"], e["src"]
        text = render_mermaid(row)
        self.assertIn('n1["W-88103"]', text)
        self.assertIn('n2 -->|"2 tx · 240,00 MAD"| n0', text)

    def test_bad_edge_or_amount(self):
        for patch in ({"dst": "W-99999"}, {"tx_count": 0}, {"relation": "USES_DEVICE"},
                      {"total_mad": "NaN"}, {"total_mad": -1}, {"total_mad": "0.001"}):
            row = deepcopy(self.rows["collector"])
            row["edges"][0].update(patch)
            with self.assertRaises(ValueError):
                render_mermaid(row)

    def test_untrusted_label_is_rejected(self):
        row = dict(self.rows["collector"], entity_id='W-01"] --> X["test')
        with self.assertRaisesRegex(ValueError, "identifier"):
            render_mermaid(row)


if __name__ == "__main__":
    unittest.main(verbosity=2)
