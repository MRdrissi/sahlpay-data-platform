"""ST-27-03: recall, estimated false positives and threshold sensitivity for US-27.

Signals are few (a handful per rule set), so the evaluation works on collected
rows; only the detectors run on the cluster.

* entity_found: the injected entity (device, collector, first wallet of the
  cycle) is signalled with the right anomaly_type.
* member_recall: injected members present in the graph that the matching
  signal also lists, divided by the injected members present in the graph.
* false_positives: signals of the same type whose entity is not the injected
  one. They are estimated: simulated data can contain genuine look-alikes.
"""

from graph.graphframes.us27_detection import apply_rules
from graph.graphframes.us27_rules import (
    ANOMALY_TYPES, COLLECTOR, DEFAULT_RULES, GROUND_TRUTH, SENSITIVITY_GRID,
    SHARED_DEVICE, TRANSFER_CYCLE, AnomalyRules,
)


# Scenario governed by each threshold of the sensitivity grid.
GOVERNS = {
    "min_wallets_per_device": SHARED_DEVICE,
    "min_distinct_payers": COLLECTOR,
    "max_avg_amount_mad": COLLECTOR,
    "min_cycle_transfers": TRANSFER_CYCLE,
}

EVALUATION_DDL = (
    "anomaly_type STRING, expected_entity STRING, entity_found BOOLEAN, "
    "expected_members INT, members_found INT, member_recall DOUBLE, "
    "signals INT, false_positives INT, false_positive_entities ARRAY<STRING>"
)
SENSITIVITY_DDL = (
    "threshold STRING, value DOUBLE, is_default BOOLEAN, anomaly_type STRING, "
    "entity_found BOOLEAN, member_recall DOUBLE, false_positives INT, total_signals INT"
)


def present_members(vertices, truth=GROUND_TRUTH) -> set:
    """Ground-truth ids that exist in the graph (the fixture holds a reduced copy)."""
    wanted = sorted({m for t in truth.values() for m in (t["entity_id"], *t["members"])})
    return {r.id for r in vertices.filter(vertices.id.isin(wanted)).select("id").collect()}


def evaluate(signal_rows, present: set, truth=GROUND_TRUTH) -> list:
    """One dict per anomaly type, in ANOMALY_TYPES order."""
    results = []
    for anomaly_type in ANOMALY_TYPES:
        expected = truth[anomaly_type]
        rows = [r for r in signal_rows if r.anomaly_type == anomaly_type]
        match = next((r for r in rows if r.entity_id == expected["entity_id"]), None)
        members = {m for m in expected["members"] if m in present}
        found = members & set(match.members) if match else set()
        others = sorted(r.entity_id for r in rows if r is not match)
        results.append({
            "anomaly_type": anomaly_type,
            "expected_entity": expected["entity_id"],
            "entity_found": match is not None,
            "expected_members": len(members),
            "members_found": len(found),
            "member_recall": len(found) / len(members) if members else 0.0,
            "signals": len(rows),
            "false_positives": len(others),
            "false_positive_entities": others,
        })
    return results


def sensitivity(outputs, present: set, grid=SENSITIVITY_GRID,
                base: AnomalyRules = DEFAULT_RULES, truth=GROUND_TRUTH) -> list:
    """Apply every grid value of every threshold to the cached detector outputs."""
    rows = []
    defaults = base.as_dict()
    for threshold, values in grid.items():
        anomaly_type = GOVERNS[threshold]
        for value in values:
            signals = apply_rules(*outputs, base.with_overrides(**{threshold: value})).collect()
            result = next(e for e in evaluate(signals, present, truth)
                          if e["anomaly_type"] == anomaly_type)
            rows.append({
                "threshold": threshold,
                "value": float(value),
                "is_default": value == defaults[threshold],
                "anomaly_type": anomaly_type,
                "entity_found": result["entity_found"],
                "member_recall": result["member_recall"],
                "false_positives": result["false_positives"],
                "total_signals": len(signals),
            })
    return rows


def format_evaluation(results: list) -> str:
    lines = [f"{'Scenario':<15} | {'Expected':<19} | Found | Members  | Recall | FP | False positives",
             "-" * 96]
    for r in results:
        members = f"{r['members_found']}/{r['expected_members']}"
        lines.append(
            f"{r['anomaly_type']:<15} | {r['expected_entity']:<19} | {'yes' if r['entity_found'] else 'NO':<5} | "
            f"{members:<8} | {r['member_recall']:>5.0%} | {r['false_positives']:>2} | "
            f"{', '.join(r['false_positive_entities']) or '-'}"
        )
    return "\n".join(lines)


def format_sensitivity(rows: list) -> str:
    lines = [f"{'Threshold':<23} | {'Value':>6} | {'Scenario':<15} | Found | Recall | FP | Signals",
             "-" * 84]
    for r in rows:
        value = f"{r['value']:g}" + ("*" if r["is_default"] else "")
        lines.append(
            f"{r['threshold']:<23} | {value:>6} | {r['anomaly_type']:<15} | "
            f"{'yes' if r['entity_found'] else 'NO':<5} | {r['member_recall']:>5.0%} | "
            f"{r['false_positives']:>2} | {r['total_signals']:>7}"
        )
    lines.append("* default value")
    return "\n".join(lines)
