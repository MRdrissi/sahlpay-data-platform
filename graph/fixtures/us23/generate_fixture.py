"""Reproduce the US-23 fixture without Spark. Expected edges are hand-defined."""

import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DEVICE = "D-FRAUD-SHARED-000"
COLLECTOR = "W-88999"

# Transaction number, minute, payer, payee, device, status, amount in MAD.
EVENTS = [
    (1, 0, "W-88001", "M-001", DEVICE, "COMPLETED", 100),
    (2, 1, "W-88002", "M-002", DEVICE, "COMPLETED", 110),
    (3, 2, "W-88003", "M-003", DEVICE, "COMPLETED", 130),
    (4, 3, "W-88101", "W-88102", "D-88101", "COMPLETED", 120),
    (5, 4, "W-88102", "W-88103", "D-88102", "COMPLETED", 120),
    (6, 5, "W-88103", "W-88101", "D-88103", "COMPLETED", 120),
    (7, 6, "W-88101", "W-88102", "D-88101", "COMPLETED", 120),
    (8, 7, "W-88200", COLLECTOR, "D-88200", "COMPLETED", 10),
    (9, 8, "W-88201", COLLECTOR, "D-88201", "COMPLETED", 15),
    (10, 9, "W-88202", COLLECTOR, "D-88202", "COMPLETED", 20),
    (11, 10, "W-50001", "M-004", "D-50001", "AUTHORIZED", 80),
    (11, 11, "W-50001", "M-004", "D-50001", "COMPLETED", 80),
    (12, 12, "W-50002", "M-005", "D-50002", "REJECTED", 60),
]

# The six weakly connected components include a merchant with degree zero.
COMPONENTS = [
    ["W-88001", "W-88002", "W-88003", DEVICE, "M-001", "M-002", "M-003"],
    ["W-88101", "W-88102", "W-88103", "D-88101", "D-88102", "D-88103"],
    ["W-88200", "W-88201", "W-88202", COLLECTOR, "D-88200", "D-88201", "D-88202"],
    ["W-50001", "D-50001", "M-004"],
    ["W-50002", "D-50002"],
    ["M-005"],
]

# Each tuple gives src, dst, event count, amount, first and last event minute.
REFERENCE = {
    "USES_DEVICE": [
        ("W-88001", DEVICE, 1, 0, 0, 0),
        ("W-88002", DEVICE, 1, 0, 1, 1),
        ("W-88003", DEVICE, 1, 0, 2, 2),
        ("W-88101", "D-88101", 2, 0, 3, 6),
        ("W-88102", "D-88102", 1, 0, 4, 4),
        ("W-88103", "D-88103", 1, 0, 5, 5),
        ("W-88200", "D-88200", 1, 0, 7, 7),
        ("W-88201", "D-88201", 1, 0, 8, 8),
        ("W-88202", "D-88202", 1, 0, 9, 9),
        ("W-50001", "D-50001", 2, 0, 10, 11),
        ("W-50002", "D-50002", 1, 0, 12, 12),
    ],
    "TRANSFERS_TO": [
        ("W-88101", "W-88102", 2, 240, 3, 6),
        ("W-88102", "W-88103", 1, 120, 4, 4),
        ("W-88103", "W-88101", 1, 120, 5, 5),
        ("W-88200", COLLECTOR, 1, 10, 7, 7),
        ("W-88201", COLLECTOR, 1, 15, 8, 8),
        ("W-88202", COLLECTOR, 1, 20, 9, 9),
    ],
    "PAYS_MERCHANT": [
        ("W-88001", "M-001", 1, 100, 0, 0),
        ("W-88002", "M-002", 1, 110, 1, 1),
        ("W-88003", "M-003", 1, 130, 2, 2),
        ("W-50001", "M-004", 1, 80, 11, 11),
    ],
}


def vid(identifier):
    return int(hashlib.sha256(identifier.encode("utf-8")).hexdigest()[:15], 16)


def timestamp(minute):
    return f"2026-11-07T08:{minute:02d}:00Z"


def degrees(vertices, edges):
    table = {v["id"]: {"in_degree": 0, "out_degree": 0, "degree": 0}
             for v in vertices}
    for edge in edges:
        src, dst = table[edge["src"]], table[edge["dst"]]
        src["out_degree"] += 1
        dst["in_degree"] += 1
        src["degree"] += 1
        dst["degree"] += 1
    return table


def generate(directory=ROOT):
    transactions = [
        {
            "tx_id": f"TX-{number:010d}",
            "type": "P2M" if payee.startswith("M-") else "P2P",
            "payer_wallet": payer, "payee_id": payee, "device_id": device,
            "city": "Rabat", "channel": "APP", "status": status,
            "amount_mad": amount, "event_time": timestamp(minute),
            "amount_band": "micro" if amount < 50 else "standard",
        }
        for number, minute, payer, payee, device, status, amount in EVENTS
    ]
    types = {"W": "wallet", "D": "device", "M": "merchant"}
    vertices = [
        {"id": key, "vid": vid(key), "vertex_type": types[key[0]]}
        for group in COMPONENTS for key in group
    ]
    edges = [
        {
            "src": src, "dst": dst, "src_vid": vid(src), "dst_vid": vid(dst),
            "relation": relation, "tx_count": count, "total_mad": amount,
            "first_seen": timestamp(first), "last_seen": timestamp(last),
        }
        for relation, records in REFERENCE.items()
        for src, dst, count, amount, first, last in records
    ]
    expected = {
        "event_count": 13, "distinct_tx_ids": 12, "vertex_count": 26, "edge_count": 21,
        "vertex_types": {"wallet": 12, "device": 9, "merchant": 5},
        "relation_types": {"USES_DEVICE": 11, "TRANSFERS_TO": 6, "PAYS_MERCHANT": 4},
        "shared_device": {"id": DEVICE, "wallets": ["W-88001", "W-88002", "W-88003"],
                          "wallet_count": 3, "pair_count": 3},
        "cycles": [["W-88101", "W-88102", "W-88103"]],
        "collector": {"id": COLLECTOR, "payers": ["W-88200", "W-88201", "W-88202"],
                      "payer_count": 3, "total_mad": 45, "average_mad": 15},
        "connected_components": COMPONENTS,
        "degrees": degrees(vertices, edges),
        "degrees_by_relation": {
            rel: degrees(vertices, [e for e in edges if e["relation"] == rel])
            for rel in REFERENCE
        },
    }
    for name, rows in (("transactions", transactions), ("vertices", vertices), ("edges", edges)):
        content = "".join(json.dumps(row) + "\n" for row in rows)
        (directory / f"{name}.jsonl").write_text(content, encoding="utf-8", newline="\n")
        print(f"{name}.jsonl: {len(rows)}")
    (directory / "expected_metrics.json").write_text(
        json.dumps(expected, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print(f"Weak components: {len(COMPONENTS)}")


if __name__ == "__main__":
    generate()
