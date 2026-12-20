"""Subgraph DOT rendering and backend client error handling."""

import json
from decimal import Decimal

import pytest

from backend_client import BackendClient, BackendError, _detail
from graph_view import describe, to_dot


def edge(src, dst, relation="TRANSFERS_TO", count=1, total="10"):
    return {"src": src, "dst": dst, "relation": relation,
            "tx_count": count, "total_mad": Decimal(total)}


def test_cycle_keeps_every_edge_and_highlights_the_entity():
    dot = to_dot("W-1", ["W-1", "W-2", "W-3"],
                 [edge("W-1", "W-2"), edge("W-2", "W-3"), edge("W-3", "W-1")])
    assert dot.count("->") == 3
    assert '"W-1" [shape=ellipse' in dot and "penwidth=2.6" in dot
    assert "rankdir=LR" in dot


def test_large_star_is_bounded_and_merged():
    payers = [f"W-{i}" for i in range(40)]
    dot = to_dot("W-99", ["W-99", *payers], [edge(p, "W-99", total="5") for p in payers])
    # 7 visible payers + one merged edge from "+33 autres".
    assert dot.count("->") == 8
    assert "+33 autres" in dot
    assert "33 tx" in dot and "165,00 MAD" in dot
    assert "rankdir=TB" in dot


def test_cycle_description_follows_the_loop():
    text = describe("transfer_cycle", "W-1", ["W-1", "W-2", "W-3"],
                    [edge("W-2", "W-3", count=2), edge("W-1", "W-2", count=2),
                     edge("W-3", "W-1", count=2)])
    assert text == ("**3** portefeuilles se renvoient de l'argent en boucle : "
                    "**W-1 → W-2 → W-3 → W-1**. **6** transferts pour **30,00 MAD** au total.")


def test_collector_description_counts_payers_and_average():
    payers = [f"W-{i}" for i in range(4)]
    text = describe("collector", "W-99", payers, [edge(p, "W-99", total="5") for p in payers])
    assert "**W-99** a reçu **4** petits transferts de **4** portefeuilles" in text
    assert "**20,00 MAD** au total (**5,00 MAD** en moyenne)" in text


def test_shared_device_description_counts_wallets():
    wallets = [f"W-{i}" for i in range(16)]
    text = describe("shared_device", "D-1", wallets,
                    [edge(w, "D-1", relation="USES_DEVICE") for w in wallets])
    assert text.startswith("L'appareil **D-1** est utilisé par **16** portefeuilles")


def test_node_style_follows_the_id_prefix():
    dot = to_dot("D-1", ["D-1", "W-1"], [edge("W-1", "D-1", "USES_DEVICE")])
    assert '"D-1" [shape=box' in dot
    assert "utilise" in dot and " tx" not in dot


def test_labels_are_escaped():
    dot = to_dot('W-"x"', ['W-"x"'], [])
    assert '"W-\\"x\\""' in dot


def test_fastapi_validation_detail_is_readable():
    raw = json.dumps({"detail": [
        {"loc": ["body", "amount_mad"], "msg": "Input should be greater than 0"},
    ]}).encode()
    assert _detail(raw) == "amount_mad: Input should be greater than 0"
    assert _detail(b'{"detail": "Transaction not found"}') == "Transaction not found"


def test_unreachable_backend_raises_backend_error():
    with pytest.raises(BackendError) as error:
        BackendClient("http://127.0.0.1:9", timeout=1).health()
    assert error.value.status is None
