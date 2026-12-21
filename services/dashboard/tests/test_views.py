"""Subgraph rendering (EPIC-06 Mermaid), descriptions and backend client errors."""

import json
from decimal import Decimal

import pytest

from backend_client import BackendClient, BackendError, _detail
from graph_view import MERMAID_SCRIPT, describe, mermaid_code, mermaid_page


def edge(src, dst, relation="TRANSFERS_TO", count=1, total="10"):
    return {"src": src, "dst": dst, "relation": relation,
            "tx_count": count, "total_mad": Decimal(total)}


def signal(kind, entity, members, edges):
    return {"anomaly_type": kind, "entity_id": entity, "members": members, "edges": edges}


def test_cycle_uses_the_epic06_mermaid_renderer():
    code = mermaid_code(signal("transfer_cycle", "W-1", ["W-1", "W-2", "W-3"],
                               [edge("W-2", "W-3"), edge("W-1", "W-2", count=2, total="240"),
                                edge("W-3", "W-1")]))
    assert code.startswith("flowchart LR")
    assert code.count("-->") == 3
    assert '"2 tx / 240,00 MAD"' in code and "classDef focus" in code


def test_large_star_is_bounded():
    payers = [f"W-{i:02d}" for i in range(40)]
    code = mermaid_code(signal("collector", "W-99", payers,
                               [edge(p, "W-99", total="5") for p in payers]))
    assert code.count("-->") == 5
    assert "Collecteur : W-99 (5/40 affichés)" in code


def test_case_page_shows_everything_once_the_diagram_is_drawn():
    page = mermaid_page('flowchart LR\n    n0(["A"]) -->|"1 tx"| n1', "Détecté le 20/12",
                        "**3** portefeuilles <x>", "légende")
    assert "&quot;1 tx&quot;" in page and "-->" not in page
    assert f'src="{MERMAID_SCRIPT}"' in page and "cdn" not in page
    # Hidden until mermaid.run() resolves; markdown bold kept, HTML escaped.
    assert "visibility: hidden" in page and 'classList.add("ready")' in page
    assert "<b>3</b> portefeuilles &lt;x&gt;" in page
    assert "Détecté le 20/12" in page and "légende" in page
    # Zoom out / in buttons over the drawing.
    assert page.index('id="reset"') < page.index('id="out"') < page.index('id="in"')
    # Moved by dragging, never by scrollbars.
    assert "pointermove" in page and "overflow: auto" not in page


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
