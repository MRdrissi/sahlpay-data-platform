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
      /* checklist_menu: the "all" box is bold and set apart */
      [class*="_all_box"] {{ border-bottom:1px solid {p['border']}; padding-bottom:.6rem;
                            margin-bottom:.15rem; }}
      [class*="_all_box"] p {{ font-weight:600; }}
      /* Simulator table: header of sort buttons, one line per payment. */
      .sp-cell {{ font-size:.85rem; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
      .sp-cell-strong {{ font-weight:600; }}
      .sp-muted {{ color:{p['muted']}; }}
      .sp-head {{ font-weight:600; color:{p['muted']}; }}
      .st-key-sim_table {{ padding:0 !important; overflow:hidden; }}
      .st-key-sim_head {{ background:{p['surface']}; border-bottom:1px solid {p['border']};
                          padding:.35rem .9rem; }}
      .st-key-sim_head button {{ padding:0; min-height:0; gap:.15rem; }}
      .st-key-sim_head button p {{ font-size:.85rem; font-weight:600; color:{p['muted']}; }}
      .st-key-sim_head button:hover p {{ color:{p['primary']}; }}
      [class*="st-key-sim_row_"] {{ padding:.45rem .9rem; border-bottom:1px solid {p['border']}; }}
      [class*="st-key-sim_row_"]:last-child {{ border-bottom:none; }}
      /* Status cell: the current status as a coloured chip; clicking it lists
         the allowed transitions (neutral). */
      [class*="st-key-sim_status_"] button {{ min-height:1.6rem; height:1.6rem; padding:0 .55rem;
          border:none; font-size:.8rem; font-weight:500; }}
      [class*="st-key-sim_status_"] button p {{ font-size:.8rem; }}
      [class*="st-key-sim_status_INITIATED_"] button {{ background:{p['primary']}1a; }}
      [class*="st-key-sim_status_INITIATED_"] button, [class*="st-key-sim_status_INITIATED_"] button p,
      [class*="st-key-sim_status_INITIATED_"] button svg {{ color:{p['primary']} !important; }}
      [class*="st-key-sim_status_AUTHORIZED_"] button {{ background:{p['violet']}1a; }}
      [class*="st-key-sim_status_AUTHORIZED_"] button, [class*="st-key-sim_status_AUTHORIZED_"] button p,
      [class*="st-key-sim_status_AUTHORIZED_"] button svg {{ color:{p['violet']} !important; }}
      [class*="st-key-sim_status_COMPLETED_"] button {{ background:{p['success']}1a; }}
      [class*="st-key-sim_status_COMPLETED_"] button, [class*="st-key-sim_status_COMPLETED_"] button p,
      [class*="st-key-sim_status_COMPLETED_"] button svg {{ color:{p['success']} !important; }}
      /* Transitions menu: compact list, as wide as its longest status. */
      [data-testid="stPopoverBody"]:has([class*="st-key-sim_to_"]) {{
          min-width:0 !important; width:auto !important; padding:.3rem !important; }}
      [data-testid="stPopoverBody"]:has([class*="st-key-sim_to_"]) [data-testid="stVerticalBlock"] {{
          gap:0 !important; }}
      [class*="st-key-sim_to_"] button {{ justify-content:flex-start; width:100%; min-height:0;
          height:1.9rem; padding:0 .7rem; border-radius:.35rem; }}
      [class*="st-key-sim_to_"] button p {{ font-size:.8rem; }}
      [class*="st-key-sim_to_"] button:hover {{ background:{p['surface']}; }}
      .st-key-sim_query [data-testid="InputInstructions"] {{ display:none; }}
      .st-key-sim_query_box input::placeholder {{ font-size:.85rem; }}
      .sp-page {{ font-size:.85rem; color:{p['muted']}; }}
      .st-key-sim_pager button {{ min-height:2rem; height:2rem; width:2rem; padding:0; }}
      .st-key-sim_query [data-baseweb="input"], .st-key-sim_query [data-baseweb="base-input"] {{
          height:2rem; }}
      .sp-legend {{ font-size:.85rem; color:{p['muted']}; }}
      /* Anomalies table: no fullscreen button, hand cursor over the rows. */
      .st-key-anomaly_table_card [data-testid="stElementToolbar"] {{ display:none !important; }}
      .st-key-anomaly_table_card [data-testid="stDataFrame"] canvas,
      .st-key-anomaly_table_card [data-testid="stDataFrame"] .dvn-scroller {{ cursor:pointer !important; }}
      /* Subgraph dialog: centred, about 80 % of the page, graph in the middle;
         no fullscreen button (the dialog is already large). */
      [data-testid="stDialog"] {{ align-items:center !important; }}
      [data-testid="stDialog"]:has(.st-key-anomaly_subgraph) > div {{ width:80vw !important; max-width:80vw !important;
                                       height:90vh; max-height:90vh; }}
      [data-testid="stDialog"]:has(.st-key-anomaly_subgraph) [role="dialog"] {{ width:100%; height:100%; flex-direction:column; }}
      [data-testid="stDialog"] [data-testid="stLayoutWrapper"]:has(.st-key-anomaly_subgraph) {{
          flex:1; }}
      [data-testid="stDialog"]:has(.st-key-anomaly_subgraph) [role="dialog"] > div:last-child {{ flex:1; display:flex;
                                       flex-direction:column; overflow:hidden; min-height:0; }}
      [data-testid="stDialog"]:has(.st-key-anomaly_subgraph) [role="dialog"] > div:last-child > [data-testid="stVerticalBlock"] {{
          flex:1; }}
      .st-key-anomaly_subgraph {{ flex:1; min-height:0; }}
      /* The case frame fills the dialog below its title: no inner scrolling. */
      .st-key-anomaly_subgraph [data-testid="stElementContainer"],
      .st-key-anomaly_subgraph iframe {{ flex:1; height:100% !important; min-height:0; }}
      [data-testid="stDialog"] [data-testid="stElementToolbar"] {{ display:none !important; }}
      .sp-count-label {{ flex:1; }}
      .sp-count-value {{ font-size:1.5rem; font-weight:700; line-height:1; }}
      .sp-count-desc {{ font-size:.85rem; color:{p['muted']}; margin-top:.5rem; line-height:1.4;
                        min-height:2.8em; }}
      [class*="st-key-"][class*="_menu"] button {{ min-height:2rem; height:2rem; padding:0 .75rem; }}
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
      /* Same width on every page: only the text changes. */
      .sp-source {{ display:inline-flex; align-items:center; justify-content:center;
                    width:8.5rem; box-sizing:border-box; gap:.4rem; font-size:.85rem;
                    color:{p['muted']}; border:1px solid {p['border']}; border-radius:999px;
                    padding:.25rem .7rem; background:{p['surface']}; }}
    </style>
    """)


def page_header(title: str, icon_name: str, tag: str, tag_icon: str) -> None:
    """Page title with its icon, and a tag on the same row: the processing
    mode of the page (streaming or batch) or its data source."""
    with st.container(key="page_header", horizontal=True, vertical_alignment="center"):
        with st.container():
            st.html(f'<div class="sp-page-title">{icon(icon_name, PALETTE["primary"], 24)}'
                    f"{escape(title)}</div>")
        with st.container(width="content"):
            st.html(
                f'<span class="sp-source">{icon(tag_icon, PALETTE["muted"], 15)}'
                f"{escape(tag)}</span>"
            )


def checklist_menu(label: str, options: list, *, key: str, all_label: str, icon_name: str,
                   plural: str, format_func=str, disabled: bool = False) -> list:
    """Drop-down menu of checkboxes with an "all" box on top, under a field
    label. Widget keys: {key}_all, {key}_{option}, popover {key}_menu.
    The selection is never empty: clearing the last box, or the "all" box,
    selects everything again. Button summary: all_label, "Rabat" or
    "3 {plural}"."""

    all_key = f"{key}_all"
    option_key = lambda option: f"{key}_{option}"  # noqa: E731
    st.session_state.setdefault(all_key, True)
    for option in options:
        st.session_state.setdefault(option_key(option), True)

    def select_all() -> None:
        st.session_state[all_key] = True
        for option in options:
            st.session_state[option_key(option)] = True

    def toggle_one() -> None:
        if not any(st.session_state[option_key(o)] for o in options):
            select_all()
        st.session_state[all_key] = all(st.session_state[option_key(o)] for o in options)

    chosen = [o for o in options if st.session_state[option_key(o)]]
    if len(chosen) == len(options):
        summary = all_label
    elif len(chosen) == 1:
        summary = format_func(chosen[0])
    else:
        summary = f"{len(chosen)} {plural}"

    with st.container(key=f"{key}_box", width="content", gap=None):
        field_label(label)
        with st.popover(summary, icon=icon_name, key=f"{key}_menu", disabled=disabled):
            with st.container(key=f"{key}_all_box"):
                st.checkbox(all_label, key=all_key, on_change=select_all)
            for option in options:
                st.checkbox(format_func(option), key=option_key(option), on_change=toggle_one)
    return chosen


def count_card(label: str, count: int, icon_name: str, color: str, description: str) -> None:
    """Title and count on one row, a two-line description below: all cards
    of a row keep the same height."""

    st.html(f"""
      <div class="sp-card sp-count-card">
        <div class="sp-card-head">
          <span class="sp-card-icon" style="background:{color}1a">{icon(icon_name, color, 18)}</span>
          <span class="sp-count-label">{escape(label)}</span>
          <span class="sp-count-value" style="color:{color}">{integer(count)}</span>
        </div>
        <div class="sp-count-desc">{escape(description)}</div>
      </div>
    """)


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
