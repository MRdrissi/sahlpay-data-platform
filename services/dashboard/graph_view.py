"""Subgraph of a graph_analysis signal: Mermaid flowchart of EPIC-06
(graph/graphframes/us28_mermaid.py, reused as is), drawn by mermaid.js in
the browser, and a plain-language description of the case.
"""

import html
import re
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


def mermaid_code(row) -> str:
    """Flowchart of one graph_analysis row (at most 6 nodes, centre included).
    The EPIC-06 labels separate their parts with "·"; the dashboard shows
    "/" between count and amount, and ":" after the entity type."""

    code = render_mermaid({
        "anomaly_type": row["anomaly_type"],
        "entity_id": row["entity_id"],
        "members": list(row["members"]),
        "edges": [dict(edge) for edge in row["edges"]],
    })
    return code.replace(" tx · ", " tx / ").replace(" · ", " : ")


FONT_URL = "https://fonts.googleapis.com/css2?family=Outfit:wght@400;600;700&display=swap"
TEXT_COLOR, MUTED_COLOR = "#0f172a", "#64748b"


def _bold(markdown: str) -> str:
    """**x** of describe() as <b>x</b>, the rest escaped."""
    return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", html.escape(markdown, quote=False))


def legend() -> str:
    span = lambda colour, text: f'<b style="color:{colour}">{text}</b>'  # noqa: E731
    return (
        f"Entité signalée {span(FOCUS_COLOR, 'en vert foncé')}, portefeuilles membres "
        f"{span(WALLET_COLOR, 'en bleu')} ; chaque flèche cumule les transactions d'une "
        "arête (nombre et montant). Au plus cinq membres sont affichés, les plus actifs. "
        "Un signalement est une piste à examiner, pas une preuve de fraude."
    )


def mermaid_page(code: str, caption: str = "", description: str = "",
                 legend_html: str = "") -> str:
    """HTML of the component iframe: caption, description, the flowchart and
    the legend. Nothing shows until mermaid.js has drawn the flowchart; the
    drawing is then scaled to fill the space left, centred."""

    return f"""<!DOCTYPE html>
<html><head>
<link rel="stylesheet" href="{FONT_URL}">
<style>
  html, body {{ height: 100%; margin: 0; }}
  body {{ display: flex; flex-direction: column; gap: .75rem; visibility: hidden;
          font-family: Outfit, sans-serif; color: {TEXT_COLOR}; }}
  body.ready {{ visibility: visible; }}
  .caption {{ font-size: .85rem; color: {MUTED_COLOR}; }}
  .description {{ font-size: 1rem; line-height: 1.5; }}
  .legend {{ font-size: .85rem; color: {MUTED_COLOR}; line-height: 1.5; }}
  .graph-box {{ flex: 1; min-height: 0; position: relative; border: 1px solid #e2e8f0;
                border-radius: .75rem; background: #fcfdfe; overflow: hidden; }}
  /* No scrollbars: the drawing is moved by dragging it. */
  .graph {{ position: absolute; inset: 0; overflow: hidden; cursor: grab;
            touch-action: none; user-select: none; }}
  .graph.dragging {{ cursor: grabbing; }}
  .stage {{ position: absolute; left: 0; top: 0; width: 100%; height: 100%;
            transform-origin: 0 0; }}
  .stage svg {{ display: block; width: 100%; height: 100%; max-width: none !important; }}
  .zoom {{ position: absolute; top: .5rem; right: .5rem; display: flex; gap: .25rem; z-index: 1; }}
  .zoom button {{ display: flex; align-items: center; justify-content: center; padding: 0;
                  width: 2rem; height: 2rem; border: 1px solid #e2e8f0; border-radius: .5rem;
                  background: #fff; color: {TEXT_COLOR}; font-size: 1.1rem; line-height: 1;
                  cursor: pointer; font-family: inherit; }}
  .zoom button:hover {{ border-color: #2563eb; color: #2563eb; }}
  .zoom button:disabled {{ opacity: .4; cursor: default; }}
</style></head>
<body>
<div class="caption">{html.escape(caption)}</div>
<div class="description">{_bold(description)}</div>
<div class="graph-box">
  <div class="zoom">
    <button id="reset" type="button" aria-label="Réinitialiser"><svg width="15" height="15"
      viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"
      stroke-linejoin="round"><path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8"/>
      <path d="M3 3v5h5"/></svg></button>
    <button id="out" type="button" aria-label="Zoom arrière">−</button>
    <button id="in" type="button" aria-label="Zoom avant">+</button>
  </div>
  <div class="graph"><div class="stage"><pre class="mermaid">{html.escape(code)}</pre></div></div>
</div>
<div class="legend">{legend_html}</div>
<script src="{MERMAID_SCRIPT}"></script>
<script>
  mermaid.initialize({{
    startOnLoad: false, securityLevel: "strict", theme: "base",
    themeVariables: {{ fontFamily: "Outfit, sans-serif", fontSize: "14px",
                      edgeLabelBackground: "#ffffff", lineColor: "#94a3b8" }},
    flowchart: {{ useMaxWidth: false }}
  }});
  // Zoom and pan: 1 = fitted to the box. The stage is scaled and moved
  // with a CSS transform; zooming keeps the centre of the view in place.
  const STEPS = [0.5, 0.75, 1, 1.25, 1.5, 2, 2.5, 3];
  const view = document.querySelector(".graph");
  const stage = document.querySelector(".stage");
  let step = STEPS.indexOf(1), x = 0, y = 0;
  const scale = () => STEPS[step];
  function draw() {{
    stage.style.transform = `translate(${{x}}px, ${{y}}px) scale(${{scale()}})`;
    document.getElementById("out").disabled = step === 0;
    document.getElementById("in").disabled = step === STEPS.length - 1;
  }}
  function zoom(delta) {{
    const before = scale();
    step = Math.min(STEPS.length - 1, Math.max(0, step + delta));
    const ratio = scale() / before, cx = view.clientWidth / 2, cy = view.clientHeight / 2;
    x = cx - (cx - x) * ratio; y = cy - (cy - y) * ratio;
    draw();
  }}
  document.getElementById("out").onclick = () => zoom(-1);
  document.getElementById("in").onclick = () => zoom(1);
  // Back to the initial view: fitted to the box, not moved.
  document.getElementById("reset").onclick = () => {{
    step = STEPS.indexOf(1); x = 0; y = 0; draw();
  }};
  let drag = null;
  view.addEventListener("pointerdown", (e) => {{
    drag = {{ px: e.clientX - x, py: e.clientY - y }};
    view.setPointerCapture(e.pointerId); view.classList.add("dragging");
  }});
  view.addEventListener("pointermove", (e) => {{
    if (!drag) return;
    x = e.clientX - drag.px; y = e.clientY - drag.py; draw();
  }});
  const stop = () => {{ drag = null; view.classList.remove("dragging"); }};
  view.addEventListener("pointerup", stop);
  view.addEventListener("pointercancel", stop);
  draw();

  // Draw once Outfit is loaded, so the node boxes are measured with it.
  document.fonts.load("14px Outfit").catch(() => null)
    .then(() => mermaid.run({{ querySelector: ".mermaid" }})).then(() => {{
    const svg = document.querySelector(".stage svg");
    // Fit the viewBox to the space left (centred, aspect ratio kept).
    svg.removeAttribute("width"); svg.removeAttribute("height");
    svg.style.maxWidth = "100%";
    svg.setAttribute("preserveAspectRatio", "xMidYMid meet");
    const pre = document.querySelector(".mermaid");
    pre.style.width = "100%"; pre.style.height = "100%"; pre.style.margin = "0";
    document.body.classList.add("ready");
  }});
</script>
</body></html>"""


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
