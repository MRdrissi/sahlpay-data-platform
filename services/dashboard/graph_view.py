"""DOT text of a suspicious subgraph, rendered by st.graphviz_chart.

Built only from the members and edges columns of graph_analysis.
Node shape and colour follow the vertex type given by the id prefix
(W- wallet, D- device, M- merchant). Size is bounded by max_nodes.
"""

from decimal import Decimal


NODE_STYLE = {
    "W-": ("ellipse", "#dbeafe", "#2563eb"),   # wallet
    "D-": ("box", "#fef3c7", "#d97706"),       # device
    "M-": ("component", "#d1fae5", "#059669"),  # merchant
}
DEFAULT_STYLE = ("ellipse", "#f1f5f9", "#64748b")

RELATION_LABEL = {
    "USES_DEVICE": "utilise",
    "TRANSFERS_TO": "transfère",
    "PAYS_MERCHANT": "paie",
}


def _quote(text: str) -> str:
    escaped = str(text).replace("\\", "\\\\").replace('"', '\\"')
    return '"' + escaped.replace("\n", "\\n") + '"'


def _style(node_id: str):
    for prefix, style in NODE_STYLE.items():
        if node_id.startswith(prefix):
            return style
    return DEFAULT_STYLE


def _amount(value) -> str:
    value = Decimal(str(value))
    return f"{value:,.2f}".replace(",", " ").replace(".", ",") + " MAD"


def to_dot(entity_id: str, members, edges, max_nodes: int = 8) -> str:
    """Directed graph; the flagged entity is highlighted; extra nodes are
    summarised in one "+N autres" node. Small groups (cycles) read left
    to right, larger stars top to bottom so they stay wide and short."""

    members = list(dict.fromkeys([entity_id, *list(members)]))
    shown = members[:max_nodes]
    hidden = len(members) - len(shown)
    visible = set(shown)

    lines = [
        "digraph G {",
        f'  graph [rankdir={"LR" if len(members) <= 4 else "TB"}, '
        'bgcolor="transparent", pad="0.2", nodesep="0.3", ranksep="0.6"];',
        '  node [fontname="Helvetica", fontsize=11, style="filled", penwidth=1.2];',
        '  edge [fontname="Helvetica", fontsize=9, color="#94a3b8", fontcolor="#475569"];',
    ]
    for node in shown:
        shape, fill, border = _style(node)
        width = 2.6 if node == entity_id else 1.2
        lines.append(
            f"  {_quote(node)} [shape={shape}, fillcolor={_quote(fill)}, "
            f"color={_quote(border)}, penwidth={width}];"
        )
    if hidden:
        lines.append(
            f'  "__more__" [label="+{hidden} autres", shape=note, '
            f'fillcolor="#f8fafc", color="#cbd5e1"];'
        )

    # Edges touching hidden nodes are merged into one edge per
    # (source, target, relation), with summed counts and amounts.
    merged = {}
    for edge in edges:
        src, dst = edge["src"], edge["dst"]
        if src not in visible and dst not in visible:
            continue
        key = (
            src if src in visible else "__more__",
            dst if dst in visible else "__more__",
            edge["relation"],
        )
        count, total = merged.get(key, (0, Decimal(0)))
        merged[key] = (count + int(edge["tx_count"]), total + Decimal(str(edge["total_mad"])))

    for (src, dst, relation), (count, total) in merged.items():
        label = RELATION_LABEL.get(relation, relation)
        if relation != "USES_DEVICE":
            label += f"\n{count} tx · {_amount(total)}"
        lines.append(f"  {_quote(src)} -> {_quote(dst)} [label={_quote(label)}];")

    lines.append("}")
    return "\n".join(lines)
