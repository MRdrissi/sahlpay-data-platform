"""Subgraph of a graph_analysis signal: Mermaid flowchart of EPIC-06
(graph/graphframes/us28_mermaid.py, reused as is), drawn by mermaid.js in
the browser, and a plain-language description of the case.
"""

import html
import sys
from decimal import Decimal
from pathlib import Path

from contracts import COLLECTOR, SHARED_DEVICE, TRANSFER_CYCLE

try:  # in the image, graph/ is copied next to the app (Dockerfile)
    from graph.graphframes.us28_mermaid import render_mermaid
except ModuleNotFoundError:  # local run: repository root
    sys.path.append(str(Path(__file__).resolve().parents[2]))
    from graph.graphframes.us28_mermaid import render_mermaid


# Colours of render_mermaid (classDef focus / wallet), for the legend.
FOCUS_COLOR = "#0F766E"
WALLET_COLOR = "#2563EB"
# Served by Streamlit static serving (static/, downloaded in the Dockerfile).
MERMAID_SCRIPT = "/app/static/mermaid.min.js"
# The drawing is scaled down to fit the dialog frame (views/anomalies.py).
SUBGRAPH_MAX_PX = 340


def mermaid_code(row) -> str:
    """Flowchart of one graph_analysis row (at most 6 nodes, centre included)."""

    return render_mermaid({
        "anomaly_type": row["anomaly_type"],
        "entity_id": row["entity_id"],
        "members": list(row["members"]),
        "edges": [dict(edge) for edge in row["edges"]],
    })


def mermaid_page(code: str) -> str:
    """HTML of the component iframe: mermaid.js renders the flowchart,
    centred, at its natural size."""

    return f"""
<style>
  body {{ margin: 0; }}
  .mermaid {{ display: flex; justify-content: center; }}
  .mermaid svg {{ max-height: {SUBGRAPH_MAX_PX}px; max-width: 100%; height: auto; }}
</style>
<div class="mermaid">{html.escape(code)}</div>
<script src="{MERMAID_SCRIPT}"></script>
<script>
  mermaid.initialize({{
    startOnLoad: true, securityLevel: "strict", theme: "base",
    themeVariables: {{ fontFamily: "Outfit, sans-serif", fontSize: "14px",
                      edgeLabelBackground: "#ffffff", lineColor: "#94a3b8" }},
    flowchart: {{ useMaxWidth: false }}
  }});
</script>"""


def _amount(value) -> str:
    value = Decimal(str(value))
    return f"{value:,.2f}".replace(",", " ").replace(".", ",") + " MAD"


# Plain-language explanation per anomaly type; {placeholders} are filled
# with the figures of the case (bold in the page).
DESCRIPTIONS = {
    SHARED_DEVICE: (
        "L'appareil {entity} est utilisé par {wallets} portefeuilles différents. "
        "Plusieurs comptes sur un même appareil peuvent être contrôlés par une seule personne."
    ),
    TRANSFER_CYCLE: (
        "{wallets} portefeuilles se renvoient de l'argent en boucle : {chain}. "
        "{transfers} transferts pour {amount} au total."
    ),
    COLLECTOR: (
        "Le portefeuille {entity} a reçu {transfers} petits transferts de {payers} "
        "portefeuilles différents, pour {amount} au total ({average} en moyenne)."
    ),
}


def _cycle(entity_id: str, edges) -> str:
    """W-1 → W-2 → W-3 → W-1, following the transfers from the entity."""

    next_of = {e["src"]: e["dst"] for e in edges if e["relation"] == "TRANSFERS_TO"}
    chain, node = [entity_id], next_of.get(entity_id)
    while node and node not in chain:
        chain.append(node)
        node = next_of.get(node)
    return " → ".join(chain + ([node] if node == entity_id else []))


def describe(anomaly_type: str, entity_id: str, members, edges) -> str:
    """Markdown sentence explaining the case, figures in bold."""

    template = DESCRIPTIONS.get(anomaly_type)
    if template is None:
        return ""
    nodes = list(dict.fromkeys([entity_id, *members]))
    transfers = [e for e in edges if e["relation"] == "TRANSFERS_TO"]
    count = sum(int(e["tx_count"]) for e in transfers)
    total = sum((Decimal(str(e["total_mad"])) for e in transfers), Decimal(0))
    values = {
        "entity": entity_id,
        "wallets": len([n for n in nodes if n.startswith("W-")]),
        "payers": len(nodes) - 1,
        "chain": _cycle(entity_id, edges),
        "transfers": count,
        "amount": _amount(total),
        "average": _amount(total / count) if count else _amount(0),
    }
    return template.format(**{k: f"**{v}**" for k, v in values.items()})
