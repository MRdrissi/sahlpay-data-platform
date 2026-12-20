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

def icon_uri(name: str, color: str = "#0f172a") -> str:
    """Lucide icon (assets/icons, ISC license) recoloured, as a data URI:
    st.html sanitises inline <svg>, so the reference app's technique
    (recoloured SVG, base64) is reused."""

    svg = (ICONS_DIR / f"{name}.svg").read_text(encoding="utf-8")
    svg = svg.replace('stroke="currentColor"', f'stroke="{color}"')
    return "data:image/svg+xml;base64," + base64.b64encode(svg.encode()).decode()


def icon(name: str, color: str = "#0f172a", size: int = 20) -> str:
    return (
        f'<img src="{icon_uri(name, color)}" width="{size}" '
        f'height="{size}" alt="" style="flex-shrink:0">'
    )


SIDEBAR_WIDTH = "13.5rem"
RAIL_WIDTH = "3.75rem"
SIDE_PAD = ".5rem"
TOP_PAD = ".75rem"
BRAND_HEIGHT = "2.5rem"
BRAND_ICON = "2.25rem"
EASE = ".3s cubic-bezier(.4, 0, .2, 1)"
FADE = ".2s ease"


def _nav_key(page) -> str:
    return f"nav_{page.url_path or 'home'}"


def sidebar(entries, current) -> None:
    """Vertical navigation: one st.page_link per (page, Lucide icon).
    The icon is drawn by CSS before the link label, since st.page_link
    only takes emoji or Material icons. The current page (returned by
    st.navigation) is highlighted in blue: Streamlit marks it only with
    a generated class name."""

    p = PALETTE
    rules = []
    for page, icon_name in entries:
        key = f".st-key-{_nav_key(page)}"
        active = page.url_path == current.url_path
        color = p["primary"] if active else p["muted"]
        rules.append(f"{key} a::before {{ background-image:url('{icon_uri(icon_name, color)}'); }}")
        if active:
            rules.append(
                f"{key} a {{ background:{p['primary']}14; }}"
                f"{key} a p {{ color:{p['primary']}; font-weight:600; }}"
            )
    # Streamlit collapses the sidebar by sliding it off screen; the only
    # stable marker of that state is the "Expand sidebar" button. The
    # slide is replaced by a width transition down to the icon rail.
    collapsed = 'body:has([data-testid="stExpandSidebarButton"])'
    expanded = 'body:not(:has([data-testid="stExpandSidebarButton"]))'
    # One geometry for both states, so nothing moves on hide/show: the
    # icons sit in a column centred on the rail (RAIL_WIDTH); expanding
    # only widens the bar and fades the labels in.
    st.html(f"""
    <style>
      [data-testid="stSidebarNav"], [data-testid="stLogoSpacer"] {{ display:none; }}
      section[data-testid="stSidebar"] {{ background:{p['surface']};
          border-right:1px solid {p['border']}; transform:none !important;
          transition:width {EASE}, min-width {EASE}, max-width {EASE} !important; }}
      /* fixed width, no resize handle */
      section[data-testid="stSidebar"] > div:not([data-testid]) {{ display:none; }}
      {expanded} section[data-testid="stSidebar"] {{ width:{SIDEBAR_WIDTH} !important;
          min-width:{SIDEBAR_WIDTH} !important; max-width:{SIDEBAR_WIDTH} !important; }}
      {collapsed} section[data-testid="stSidebar"] {{ width:{RAIL_WIDTH} !important;
          min-width:{RAIL_WIDTH} !important; max-width:{RAIL_WIDTH} !important; }}
      /* Streamlit reserves a scrollbar gutter on both edges (~10px each):
         the short navigation never scrolls, so it is removed. */
      [data-testid="stSidebarContent"] {{ scrollbar-gutter:auto !important; padding:0 !important;
          width:100% !important; overflow-x:hidden !important; }}
      [data-testid="stSidebarUserContent"] {{ padding:{TOP_PAD} {SIDE_PAD} 1rem !important;
          margin:0 !important; width:100% !important; }}
      [data-testid="stSidebarUserContent"] > div {{ width:100% !important; }}

      /* collapse button, on the brand row, right side */
      [data-testid="stSidebarHeader"] {{ position:absolute; top:0; right:0; z-index:2;
          height:auto; padding:calc({TOP_PAD} + ({BRAND_HEIGHT} - 28px) / 2) .6rem 0 0; }}
      /* expand button, on the brand row, centred on the rail */
      {collapsed} [data-testid="stHeader"] {{ z-index:1000101; background:transparent; }}
      {collapsed} [data-testid="stExpandSidebarButton"] {{ position:fixed; margin:0 !important;
          top:calc({TOP_PAD} + ({BRAND_HEIGHT} - 28px) / 2);
          left:calc(({RAIL_WIDTH} - 28px) / 2); z-index:1000100; }}

      .sp-brand {{ display:flex; align-items:center; gap:.65rem; height:{BRAND_HEIGHT};
                   margin:0 0 .75rem calc(({RAIL_WIDTH} - 2 * {SIDE_PAD} - {BRAND_ICON}) / 2);
                   padding-right:3rem; overflow:hidden; transition:opacity {FADE}; }}
      .sp-brand-icon {{ display:flex; align-items:center; justify-content:center; flex-shrink:0;
                        width:{BRAND_ICON}; height:{BRAND_ICON}; border-radius:.6rem;
                        background:{p['primary']}; }}
      .sp-brand-text {{ display:flex; flex-direction:column; justify-content:center;
                        min-width:0; line-height:1.05; white-space:nowrap; }}
      .sp-brand-text b {{ font-size:1.35rem; font-weight:700; color:{p['text']}; }}
      .sp-brand-text span {{ font-size:.75rem; color:{p['muted']}; letter-spacing:.02em; }}
      {collapsed} .sp-brand {{ opacity:0; pointer-events:none; }}

      [class*="st-key-nav_"], [class*="st-key-nav_"] [data-testid="stElementContainer"],
      [class*="st-key-nav_"] [data-testid="stPageLink"],
      [class*="st-key-nav_"] [data-testid="stPageLink"] > div {{ width:100% !important; }}
      [class*="st-key-nav_"] a {{ display:flex; align-items:center; gap:.65rem; width:100%;
          overflow:hidden; border-radius:.5rem;
          padding:.5rem calc(({RAIL_WIDTH} - 2 * {SIDE_PAD} - 20px) / 2); }}
      [class*="st-key-nav_"] a::before {{ content:""; width:20px; height:20px; flex-shrink:0;
          background-size:contain; background-repeat:no-repeat; }}
      [class*="st-key-nav_"] a p {{ font-size:.95rem; color:{p['text']}; white-space:nowrap;
          transition:opacity {FADE}; }}
      {collapsed} [class*="st-key-nav_"] a p {{ opacity:0; }}
      {''.join(rules)}
    </style>
    """)
    with st.sidebar:
        st.html(
            f'<div class="sp-brand"><span class="sp-brand-icon">{icon("wallet", "#ffffff", 20)}</span>'
            '<span class="sp-brand-text"><b>SahlPay</b><span>Analytics</span></span></div>'
        )
        for page, _ in entries:
            with st.container(key=_nav_key(page)):
                st.page_link(page, label=page.title)


def apply_theme() -> None:
    p = PALETTE
    st.html(f"""
    <style>
      [data-testid="stMainBlockContainer"] {{ padding-top: 2rem !important; padding-bottom: 1.5rem !important;
                                               max-width: 1280px; }}
      .st-key-page_header {{ margin-bottom:1.25rem; }}
      .sp-page-title {{ display:flex; align-items:center; gap:.6rem; margin:0;
                        font-size:1.5rem; font-weight:700; color:{p['text']}; line-height:1.3; }}
      /* Charts and tables: no hover tooltip, only the fullscreen button (and
         its "close" twin in fullscreen), always shown, icon only. */
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbarButton"]:not(:has([aria-label="Fullscreen"],
        [aria-label="Close fullscreen"])) {{ display:none; }}
      /* The button is pinned to the top-right corner of the chart card (the
         bordered container), on the title row, instead of floating above
         the chart itself. */
      [data-testid="stVerticalBlock"]:has(> .stElementContainer
        :is([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])) {{ position:relative; }}
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"]),
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stFullScreenFrame"] > div {{ position:static !important; }}
      /* Streamlit shows the toolbar only on hover (opacity 0, z-index 0). */
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbar"] {{ opacity:1 !important; z-index:5 !important;
          top:.6rem !important; right:.6rem !important; padding:0 !important; }}
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbarButtonContainer"] {{ box-shadow:none !important;
          background:transparent !important; }}
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbar"] button {{ color:{p['muted']}; border:none;
          background:transparent; }}
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbar"] button:hover {{ color:{p['primary']};
          background:transparent; }}
      .stElementContainer:has([data-testid="stVegaLiteChart"], [data-testid="stDataFrame"])
        [data-testid="stElementToolbar"] button svg {{ width:1.25rem; height:1.25rem; }}
      /* In fullscreen the button is larger, and Streamlit's transparent app
         header (fixed, on top) is hidden: it covered the button and took
         the click. */
      .stElementContainer [aria-label="Close fullscreen"] svg {{ width:1.6rem !important;
                                                                height:1.6rem !important; }}
      body:has([aria-label="Close fullscreen"]) [data-testid="stHeader"] {{ display:none !important; }}
      [data-baseweb="tooltip"], [data-testid="stTooltipContent"] {{ display:none !important; }}
      .sp-field-label {{ font-size:14px; color:{p['text']}; margin-bottom:.35rem; }}
      /* [-] 6 h [+] stepper */
      .st-key-kpi_hours_stepper {{ border:1px solid {p['border']}; border-radius:.5rem;
                                   height:2rem; box-sizing:border-box; flex-wrap:nowrap;
                                   background:#fff; overflow:hidden; }}
      .st-key-kpi_hours_stepper button {{ border:none; border-radius:0; min-height:0; height:calc(2rem - 2px);
                                          padding:0 .65rem; background:transparent; }}
      .st-key-kpi_hours_stepper button:hover:not(:disabled) {{ background:{p['primary']}14;
                                                              color:{p['primary']}; }}
      .sp-stepper-value {{ display:inline-block; min-width:3.25rem; text-align:center;
                           font-weight:600; color:{p['text']}; font-variant-numeric:tabular-nums; }}
      .st-key-kpi_all_cities {{ border-bottom:1px solid {p['border']}; padding-bottom:.6rem;
                                 margin-bottom:.15rem; }}
      .st-key-kpi_all_cities p {{ font-weight:600; }}
      .st-key-kpi_cities_menu button {{ min-height:2rem; height:2rem; padding:0 .75rem; }}
      .sp-section {{ display:flex; align-items:center; gap:.5rem; margin:.25rem 0 .5rem;
                     font-size:1.15rem; font-weight:600; color:{p['text']}; }}
      .sp-card {{ border:1px solid {p['border']}; border-radius:.75rem; padding:.8rem 1.1rem;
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


def page_header(title: str, icon_name: str, source_label: str) -> None:
    """Page title with its icon, and the data source on the same row."""
    with st.container(key="page_header", horizontal=True, vertical_alignment="center"):
        with st.container():
            st.html(f'<div class="sp-page-title">{icon(icon_name, PALETTE["primary"], 24)}'
                    f"{escape(title)}</div>")
        with st.container(width="content"):
            st.html(
                f'<span class="sp-source">{icon("database", PALETTE["muted"], 15)}'
                f"Source : {escape(source_label)}</span>"
            )


def field_label(text: str) -> None:
    """Label above a custom control, styled like Streamlit's widget labels."""
    st.html(f'<div class="sp-field-label">{escape(text)}</div>')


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
