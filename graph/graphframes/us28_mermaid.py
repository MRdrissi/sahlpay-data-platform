"""ST-28-03. Render one graph_analysis mapping as Mermaid using only Python."""

import re
from decimal import Decimal, InvalidOperation


def _identifier(value):
    # SahlPay IDs are labels only. Never insert arbitrary Mermaid markup.
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", value):
        raise ValueError("Invalid SahlPay identifier")
    return value


def _edge_data(edge, relation):
    src, dst = _identifier(edge["src"]), _identifier(edge["dst"])
    if src == dst or edge["relation"] != relation:
        raise ValueError("Unexpected relation or self-loop")
    count = edge["tx_count"]
    if type(count) is not int or count < 1:
        raise ValueError("Expected a positive tx_count")
    try:
        amount = Decimal(str(edge["total_mad"]))
    except InvalidOperation as exc:
        raise ValueError("Invalid total_mad") from exc
    if not amount.is_finite() or amount < 0 or amount.as_tuple().exponent < -2:
        raise ValueError("Expected a finite non-negative amount in MAD with at most two decimals")
    if relation == "USES_DEVICE" and amount != 0:
        raise ValueError("Device usage cannot carry money")
    return src, dst, count, amount


def _cycle(entity, members, edges):
    """Walk the directed triangle from its canonical first wallet."""
    by_src = {e[0]: e for e in edges}
    if (len(members) != 3 or entity not in members or set(by_src) != members
            or {e[1] for e in edges} != members):
        raise ValueError("Expected a complete directed triangle")
    first = by_src[entity]
    second = by_src[first[1]]
    return [first, second, by_src[second[1]]]


def render_mermaid(signal, max_nodes=6):
    """Return a deterministic flowchart. Accept JSON mappings or Spark Row.asDict(True).

    max_nodes includes the central entity. Rank spokes by count, amount, then
    source ID. Never hide a leg of a cycle. The data itself is not modified.
    """
    kind = signal["anomaly_type"]
    device = kind == "shared_device"
    cycle = kind == "transfer_cycle"
    if not (device or cycle or kind == "collector"):
        raise ValueError("Unknown anomaly_type")
    if type(max_nodes) is not int or max_nodes < (3 if cycle else 2):
        raise ValueError("max_nodes must allow the centre and a member, or all three cycle nodes")

    entity = _identifier(signal["entity_id"])
    members = {_identifier(w) for w in signal["members"]}
    relation = "USES_DEVICE" if device else "TRANSFERS_TO"
    edges = [_edge_data(e, relation) for e in signal["edges"]]
    if not members or len(members) != len(signal["members"]) or len(edges) != len(members):
        raise ValueError("Expected one edge per distinct member")

    lines = ["flowchart LR"]
    if cycle:
        shown = _cycle(entity, members, edges)
        nodes = [e[0] for e in shown]
        label = entity
    else:
        if {e[0] for e in edges} != members or any(e[1] != entity for e in edges):
            raise ValueError("Each member must point to the centre")
        shown = sorted(edges, key=lambda e: (-e[2], -e[3], e[0]))[:max_nodes - 1]
        nodes = [entity] + [e[0] for e in shown]
        label = ("Appareil" if device else "Collecteur") + " · " + entity
        if len(shown) < len(edges):
            label += f" ({len(shown)}/{len(edges)} affichés)"

    ids = {node: f"n{i}" for i, node in enumerate(nodes)}
    lines.append(f'    n0(["{label}"]):::focus')
    for node in nodes[1:]:
        lines.append(f'    {ids[node]}["{node}"]:::wallet')
    for src, dst, count, amount in shown:
        if device:
            caption = f"{count} usage" + ("s" if count != 1 else "")
        else:
            mad = f"{amount:,.2f}".replace(",", " ").replace(".", ",")
            caption = f"{count} tx · {mad} MAD"
        lines.append(f'    {ids[src]} -->|"{caption}"| {ids[dst]}')
    lines.extend([
        "    classDef focus fill:#134E4A,stroke:#0F766E,color:#FFFFFF,stroke-width:2px",
        "    classDef wallet fill:#EFF6FF,stroke:#2563EB,color:#172554,stroke-width:1.5px",
    ])
    return "\n".join(lines)
