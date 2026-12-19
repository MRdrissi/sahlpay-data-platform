"""Shared visual components: theme, Lucide icons, cards and states.

Style of the DefectVision app (industrial-defect-ai): Outfit font,
title + tagline, bordered cards, badges, blue accent #2563eb.
Every colour carries a meaning (see PALETTE).
"""

import base64
from html import escape
from pathlib import Path

import streamlit as st


ICONS_DIR = Path(__file__).resolve().parent / "assets" / "icons"

PALETTE = {
    "primary": "#2563eb",   # navigation, activity, neutral information
    "amount": "#059669",    # money (emerald)
    "average": "#0d9488",   # average amount (teal)
    "success": "#16a34a",   # completed payments
    "danger": "#e11d48",    # rejections, collectors
    "warning": "#d97706",   # shared devices
    "violet": "#7c3aed",    # transfer cycles
    "text": "#0f172a",
    "muted": "#64748b",
    "border": "#e2e8f0",
    "surface": "#f8fafc",
}

# Ten cities, distinct and calm colours (charts).
CITY_COLORS = [
    "#2563eb", "#059669", "#d97706", "#7c3aed", "#e11d48",
    "#0891b2", "#65a30d", "#db2777", "#475569", "#ca8a04",
]


def icon(name: str, color: str = "#0f172a", size: int = 20) -> str:
    """Lucide icon (assets/icons, ISC license) as an <img> data URI:
    st.html sanitises inline <svg>, so the reference app's technique
    (recoloured SVG, base64) is reused."""

    svg = (ICONS_DIR / f"{name}.svg").read_text(encoding="utf-8")
    svg = svg.replace('stroke="currentColor"', f'stroke="{color}"')
    data = base64.b64encode(svg.encode()).decode()
    return (
        f'<img src="data:image/svg+xml;base64,{data}" width="{size}" '
        f'height="{size}" alt="" style="flex-shrink:0">'
    )


def apply_theme() -> None:
    p = PALETTE
    st.html(f"""
    <style>
      [data-testid="stMainBlockContainer"] {{ padding-top: 2rem; max-width: 1280px; }}
      .st-key-app_title h1 {{ font-size: 32px; margin-bottom: 0; }}
      .st-key-app_title [data-testid="stCaptionContainer"] p {{ font-size: 18px; }}
      .sp-section {{ display:flex; align-items:center; gap:.5rem; margin:.25rem 0 .5rem;
                     font-size:1.15rem; font-weight:600; color:{p['text']}; }}
      .sp-card {{ border:1px solid {p['border']}; border-radius:.75rem; padding:1rem 1.1rem;
                  background:#fff; height:100%; }}
      .sp-card-head {{ display:flex; align-items:center; gap:.5rem; color:{p['muted']};
                       font-size:.9rem; }}
      .sp-card-icon {{ display:flex; padding:.4rem; border-radius:.5rem; }}
      .sp-card-value {{ font-size:1.5rem; font-weight:600; color:{p['text']};
                        margin-top:.4rem; line-height:1.2; }}
      .sp-card-sub {{ font-size:.85rem; color:{p['muted']}; margin-top:.2rem; }}
      .sp-state {{ display:flex; gap:.75rem; align-items:flex-start; border-radius:.75rem;
                   padding:1rem 1.1rem; border:1px solid; }}
      .sp-state b {{ display:block; margin-bottom:.15rem; }}
      .sp-source {{ display:inline-flex; align-items:center; gap:.4rem; font-size:.85rem;
                    color:{p['muted']}; border:1px solid {p['border']}; border-radius:999px;
                    padding:.25rem .7rem; background:{p['surface']}; }}
    </style>
    """)


def app_header(source_label: str) -> None:
    with st.container(key="app_title", horizontal=True, vertical_alignment="center"):
        with st.container():
            st.title("SahlPay Analytics", anchor=False)
            st.caption("Suivez l'activité des paiements, repérez les signaux à investiguer.")
        with st.container(width="content"):
            st.html(
                f'<span class="sp-source">{icon("database", PALETTE["muted"], 15)}'
                f"Source : {escape(source_label)}</span>"
            )


def section(title: str, icon_name: str, color: str = PALETTE["primary"]) -> None:
    st.html(f'<div class="sp-section">{icon(icon_name, color)}{escape(title)}</div>')


def stat_card(label: str, value: str, icon_name: str, color: str, sub: str = "") -> None:
    sub_html = f'<div class="sp-card-sub">{escape(sub)}</div>' if sub else ""
    st.html(f"""
      <div class="sp-card">
        <div class="sp-card-head">
          <span class="sp-card-icon" style="background:{color}1a">{icon(icon_name, color, 18)}</span>
          {escape(label)}
        </div>
        <div class="sp-card-value">{escape(value)}</div>
        {sub_html}
      </div>
    """)


def state(kind: str, title: str, message: str) -> None:
    """Empty, info, warning or error state, with an icon and colour."""

    icon_name, color = {
        "empty": ("info", PALETTE["primary"]),
        "warning": ("triangle-alert", PALETTE["warning"]),
        "error": ("circle-x", PALETTE["danger"]),
        "signal": ("shield-alert", PALETTE["warning"]),
    }[kind]
    st.html(f"""
      <div class="sp-state" style="border-color:{color}55;background:{color}0d">
        {icon(icon_name, color, 22)}
        <div><b style="color:{color}">{escape(title)}</b>{escape(message)}</div>
      </div>
    """)


def mad(value: float) -> str:
    """Amount in MAD, French thousands separator."""

    return f"{value:,.2f} MAD".replace(",", "\u202f").replace(".", ",")


def integer(value: int) -> str:
    return f"{int(value):,}".replace(",", "\u202f")


def percent(value: float) -> str:
    return f"{value:.2f} %".replace(".", ",")
