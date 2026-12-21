"""Indicateurs (streaming): Gold KPIs by city (tumbling and sliding), by city
and merchant category, and wallet sessions."""

from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import charts
import store
from contracts import (CITIES, KPI_CITY_10MIN, KPI_CITY_CATEGORY, KPI_CITY_CATEGORY_SLIDING,
                       KPI_CITY_SLIDING, MERCHANT_CATEGORIES, SESSION_GAP_SECONDS,
                       WALLET_SESSIONS)
from data_access import DataNotAvailable, LakeError
from ui import (PALETTE, chart_title, checklist_menu, compact_mad, field_label, integer, percent,
                stat_cards, state)


# Sized so that each tab fits a 1080p screen without scrolling.
HEATMAP_ROW_PX = {"city": 18, "category": 28}  # 10 cities / 6 categories
BARS_HEIGHT = 120
TOP_SESSIONS = 10
TABLE_ROW_PX = 35

FIXED, SLIDING = "fixed", "sliding"
VIEWS = {FIXED: "Fixes 10 min", SLIDING: "Glissantes 5 min"}


@dataclass(frozen=True)
class Dimension:
    """One analysis axis of the page: cities, or merchant categories."""
    column: str           # "city" or "category" (display label of the category)
    title: str            # tooltip title
    tables: dict          # view -> Gold table name
    cards: tuple          # titles: events, amount, top item
    noun: str             # "ville(s)" / "catégorie(s)"


CITY = Dimension(
    "city", "Ville", {FIXED: KPI_CITY_10MIN.name, SLIDING: KPI_CITY_SLIDING.name},
    ("Événements", "Montant total", "Ville principale"), "ville(s)",
)
CATEGORY = Dimension(
    "category", "Catégorie",
    {FIXED: KPI_CITY_CATEGORY.name, SLIDING: KPI_CITY_CATEGORY_SLIDING.name},
    ("Paiements commerçants", "Montant commerçants", "Catégorie principale"), "catégorie(s)",
)


def load(table_name: str, hours: int) -> pd.DataFrame | None:
    """Data, or None after showing the empty / error state."""

    try:
        return store.recent(table_name, hours)
    except DataNotAvailable:
        state(
            "empty", "Aucun indicateur publié",
            f"La table Gold {table_name} est vide ou absente. "
            "Alimentez-la avec le pipeline Gold (US-21).",
        )
    except LakeError as exc:
        state("error", "Lecture du lac impossible", str(exc))
    return None


def select(data: pd.DataFrame, dim: Dimension, chosen: list[str]) -> pd.DataFrame:
    """Rows of the chosen cities or categories; categories get their label."""

    if dim is CATEGORY:
        data = data[data["merchant_category"].isin(chosen)]
        return data.assign(category=data["merchant_category"].map(charts.CATEGORY_LABELS)
                           .fillna(data["merchant_category"]))
    return data[data["city"].isin(chosen)]


def kpi_panel(dim: Dimension, view: str, chosen: list[str], hours: int) -> pd.Timestamp | None:
    """Cards over the whole history (fixed windows: each event counted once),
    and the charts of the chosen windows. Returns the end of the latest
    window shown (None without data)."""

    fixed = load(dim.tables[FIXED], hours)
    if fixed is None:
        return None
    fixed = select(fixed, dim, chosen)
    windows = fixed if view == FIXED else load(dim.tables[SLIDING], hours)
    if windows is None:
        return None
    windows = charts.active_windows(select(windows, dim, chosen))
    if fixed.empty or windows.empty:
        state("empty", "Aucune donnée", "Aucune fenêtre pour la sélection.")
        return None

    events = int(fixed["event_count"].sum())
    total = float(fixed["total_mad"].sum())
    rejected = int(fixed["rejected_count"].sum())
    completed = int(fixed["completed_count"].sum())
    amounts = fixed.groupby(dim.column)["total_mad"].sum()

    stat_cards([
        (dim.cards[0], integer(events), "activity", PALETTE["primary"], f"sur {hours} h"),
        (dim.cards[1], compact_mad(total), "banknote", PALETTE["amount"],
         f"{amounts.size} {dim.noun}"),
        (dim.cards[2], amounts.idxmax(), "receipt", PALETTE["average"],
         compact_mad(amounts.max())),
        ("Taux de rejet", percent(rejected * 100 / events if events else 0), "circle-x",
         PALETTE["danger"], f"{integer(completed)} complétés"),
    ])

    with st.container(border=True):
        st.markdown(f"**Événements par {dim.title.lower()}**")
        st.altair_chart(
            charts.events_heatmap(windows, HEATMAP_ROW_PX[dim.column], dim.column, dim.title),
            width="stretch")

    left, right = st.columns(2, gap="medium")
    with left, st.container(border=True):
        # The only chart that depends on the history length: shown as a badge.
        chart_title(f"Montant par {dim.title.lower()}", f"{hours} h")
        st.altair_chart(charts.amount_by_city(fixed, BARS_HEIGHT, dim.column, dim.title),
                        width="stretch")
    with right, st.container(border=True):
        st.markdown("**Taux de rejet global (%)**")
        st.altair_chart(charts.rejection_rate(windows, BARS_HEIGHT), width="stretch")
    return windows["window_end"].max()


def sessions_panel(hours: int) -> None:
    """Cards over all the sessions of the history, and the busiest ones."""

    try:
        summary, top = store.session_summary(hours, TOP_SESSIONS)
    except DataNotAvailable:
        state("empty", "Aucun indicateur publié",
              f"La table Gold {WALLET_SESSIONS.name} est vide ou absente. "
              "Alimentez-la avec le pipeline Gold (US-21).")
        return
    except LakeError as exc:
        state("error", "Lecture du lac impossible", str(exc))
        return

    sessions, events, multi = summary["sessions"], summary["events"], summary["multi"]
    busiest = top.iloc[0]
    stat_cards([
        ("Sessions", integer(sessions), "wallet", PALETTE["primary"], f"sur {hours} h"),
        ("Événements par session", f"{events / sessions:.2f}".replace(".", ","), "activity",
         PALETTE["average"], "moyenne"),
        ("Sessions répétées", percent(multi * 100 / sessions), "repeat", PALETTE["violet"],
         f"{integer(multi)} sessions"),
        ("Session la plus active", busiest["payer_wallet"], "receipt", PALETTE["amount"],
         f"{integer(busiest['event_count'])} événements"),
    ])

    # Activity: first to last event (the session ends one gap after the last).
    top = top.assign(duration_min=(top["session_duration_seconds"] - SESSION_GAP_SECONDS)
                     .clip(lower=0) / 60)
    with st.container(border=True):
        st.markdown(f"**{len(top)} sessions les plus actives**")
        st.dataframe(
            top,
            hide_index=True,
            height=TABLE_ROW_PX * (len(top) + 1) + 3,  # header + rows, no inner scroll
            column_order=["payer_wallet", "session_start", "duration_min", "event_count",
                          "total_mad", "rejection_rate"],
            column_config={
                "payer_wallet": st.column_config.TextColumn("Portefeuille"),
                "session_start": st.column_config.DatetimeColumn("Début (UTC)", format="DD/MM HH:mm"),
                "duration_min": st.column_config.NumberColumn("Activité (min)", format="%.1f"),
                "event_count": st.column_config.NumberColumn("Événements"),
                "total_mad": st.column_config.NumberColumn("Montant (MAD)", format="%.2f"),
                "rejection_rate": st.column_config.ProgressColumn(
                    "Taux de rejet", min_value=0, max_value=100, format="%.1f %%"),
            },
        )


def ago(delay: pd.Timedelta) -> str:
    seconds = max(0, int(delay.total_seconds()))
    if seconds < 60:
        return f"il y a {seconds} s"
    if seconds < 3600:
        return f"il y a {seconds // 60} min"
    return f"il y a {seconds // 3600} h {seconds % 3600 // 60:02d}"


def refreshed_caption(latest_end: pd.Timestamp | None = None) -> None:
    """Freshness of the stream: end of the latest window written to Gold
    (a window is written once the watermark closes it)."""
    now = datetime.now(timezone.utc)
    parts = [f"Mis à jour à {now:%H:%M:%S} UTC"]
    if latest_end is not None:
        parts.append(f"dernière fenêtre close à {latest_end:%H:%M} UTC ({ago(now - latest_end)})")
    parts.append(f"actualisation automatique toutes les {store.REFRESH_SECONDS} s")
    st.caption(", ".join(parts))


# One fragment per tab: each refreshes on its own, and the tab bar (outside
# the fragments) keeps the selected tab across refreshes.
@st.fragment(run_every=store.REFRESH_SECONDS)
def live_kpis(dim: Dimension, view: str, chosen: list[str], hours: int) -> None:
    refreshed_caption(kpi_panel(dim, view, chosen, hours))


@st.fragment(run_every=store.REFRESH_SECONDS)
def live_sessions(hours: int) -> None:
    sessions_panel(hours)
    refreshed_caption()


MIN_HOURS, MAX_HOURS = 1, 24


def init_controls() -> None:
    st.session_state.setdefault("kpi_hours", store.reader().config.kpi_hours)


def shift_hours(delta: int) -> None:
    hours = st.session_state["kpi_hours"] + delta
    st.session_state["kpi_hours"] = min(MAX_HOURS, max(MIN_HOURS, hours))


def hours_stepper() -> int:
    """Compact [-] 6 h [+] control for the history length."""
    hours = st.session_state["kpi_hours"]
    with st.container(key="kpi_hours_box", width="content", gap=None):
        field_label("Historique")
        with st.container(key="kpi_hours_stepper", horizontal=True, width="content",
                          vertical_alignment="center", gap=None):
            st.button("", icon=":material/remove:", key="kpi_hours_minus",
                      on_click=shift_hours, args=(-1,), disabled=hours <= MIN_HOURS)
            st.html(f'<span class="sp-stepper-value">{hours} h</span>')
            st.button("", icon=":material/add:", key="kpi_hours_plus",
                      on_click=shift_hours, args=(1,), disabled=hours >= MAX_HOURS)
    return hours


CITIES_TAB = ":material/location_city: Villes"
CATEGORIES_TAB = ":material/storefront: Catégories"
SESSIONS_TAB = ":material/account_balance_wallet: Portefeuilles"

init_controls()
# The tab bar comes after the controls: its value is the tab selected at the
# previous run (switching tab reruns the page). Villes and Catégories share the
# windows and the history; each has its own filter; Sessions have neither
# filter nor window type.
tab = st.session_state.get("kpi_tab", CITIES_TAB)
with st.container(key="kpi_controls", horizontal=True, vertical_alignment="bottom", gap="medium"):
    view = st.segmented_control(
        "Fenêtres", list(VIEWS), format_func=VIEWS.get, default=FIXED, required=True,
        key="kpi_view", disabled=tab == SESSIONS_TAB,
    )
    st.space("stretch")
    if tab == CATEGORIES_TAB:
        chosen = checklist_menu(
            "Catégories", list(MERCHANT_CATEGORIES), key="kpi_category",
            all_label="Toutes les catégories", icon_name=":material/storefront:",
            plural="catégories", format_func=lambda c: charts.CATEGORY_LABELS.get(c, c),
        )
    elif tab == CITIES_TAB:
        chosen = checklist_menu(
            "Villes", list(CITIES), key="kpi_city", all_label="Toutes les villes",
            icon_name=":material/location_on:", plural="villes",
        )
    hours = hours_stepper()

cities_tab, categories_tab, sessions_tab = st.tabs(
    [CITIES_TAB, CATEGORIES_TAB, SESSIONS_TAB], key="kpi_tab", on_change="rerun")
with cities_tab:
    if tab == CITIES_TAB:
        live_kpis(CITY, view, chosen, hours)
with categories_tab:
    if tab == CATEGORIES_TAB:
        live_kpis(CATEGORY, view, chosen, hours)
with sessions_tab:
    if tab == SESSIONS_TAB:
        live_sessions(hours)
