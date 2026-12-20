"""Indicateurs: Gold KPIs by city (tumbling and sliding) and wallet sessions."""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import charts
import store
from contracts import CITIES, KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS
from data_access import DataNotAvailable, LakeError
from ui import (PALETTE, field_label, integer, mad, percent,
                stat_card, state)


# Sized so that each tab fits a 1080p screen without scrolling.
HEATMAP_ROW_PX = 18    # 10 cities: 180 px of cells
BARS_HEIGHT = 120
TOP_SESSIONS = 10
TABLE_ROW_PX = 35

VIEWS = {
    KPI_CITY_10MIN.name: "Fixes 10 min",
    KPI_CITY_SLIDING.name: "Glissantes 5 min",
}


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


def window_label(start: pd.Timestamp, end: pd.Timestamp) -> str:
    return f"Fenêtre {start:%d/%m %H:%M} – {end:%H:%M} UTC"


def city_panel(table_name: str, cities: list[str], hours: int) -> None:
    data = load(table_name, hours)
    if data is None:
        return
    data = data[data["city"].isin(cities)]
    if data.empty:
        state("empty", "Aucune donnée", "Aucune fenêtre pour les villes sélectionnées.")
        return

    latest_start = data["window_start"].max()
    latest = data[data["window_start"] == latest_start]
    events = int(latest["event_count"].sum())
    total = float(latest["total_mad"].sum())
    rejected = int(latest["rejected_count"].sum())
    completed = int(latest["completed_count"].sum())
    label = window_label(latest_start, latest["window_end"].max())

    columns = st.columns(4)
    with columns[0]:
        stat_card("Événements", integer(events), "activity", PALETTE["primary"], label)
    with columns[1]:
        stat_card("Montant total", mad(total), "banknote", PALETTE["amount"],
                  f"{len(latest)} ville(s)")
    with columns[2]:
        stat_card("Montant moyen", mad(total / events if events else 0), "receipt",
                  PALETTE["average"], "par événement")
    with columns[3]:
        stat_card("Taux de rejet", percent(rejected * 100 / events if events else 0),
                  "circle-x", PALETTE["danger"], f"{integer(completed)} complétés")

    with st.container(border=True):
        st.markdown("**Événements par ville**")
        st.altair_chart(charts.events_heatmap(data, HEATMAP_ROW_PX), width="stretch")

    left, right = st.columns(2, gap="medium")
    with left, st.container(border=True):
        st.markdown("**Montant par ville, dernière fenêtre**")
        st.altair_chart(charts.amount_by_city(latest, BARS_HEIGHT), width="stretch")
    with right, st.container(border=True):
        st.markdown("**Taux de rejet global (%)**")
        st.altair_chart(charts.rejection_rate(data, BARS_HEIGHT), width="stretch")


def sessions_panel(hours: int) -> None:
    data = load(WALLET_SESSIONS.name, hours)
    if data is None:
        return

    columns = st.columns(3)
    with columns[0]:
        stat_card("Sessions", integer(len(data)), "wallet", PALETTE["primary"],
                  f"sur {hours} h")
    with columns[1]:
        stat_card("Événements par session", f"{data['event_count'].mean():.1f}".replace(".", ","),
                  "activity", PALETTE["average"], "moyenne")
    with columns[2]:
        stat_card("Durée médiane", f"{data['session_duration_seconds'].median() / 60:.1f} min"
                  .replace(".", ","), "timer", PALETTE["violet"], "inactivité max 5 min")

    top = data.sort_values(["event_count", "total_mad"], ascending=False).head(TOP_SESSIONS)
    top = top.assign(duration_min=top["session_duration_seconds"] / 60)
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
                "duration_min": st.column_config.NumberColumn("Durée (min)", format="%.1f"),
                "event_count": st.column_config.NumberColumn("Événements"),
                "total_mad": st.column_config.NumberColumn("Montant (MAD)", format="%.2f"),
                "rejection_rate": st.column_config.ProgressColumn(
                    "Taux de rejet", min_value=0, max_value=100, format="%.1f %%"),
            },
        )


def refreshed_caption() -> None:
    st.caption(
        f"Mis à jour à {datetime.now(timezone.utc):%H:%M:%S} UTC · "
        f"actualisation automatique toutes les {store.REFRESH_SECONDS} s"
    )


# One fragment per tab: each refreshes on its own, and the tab bar (outside
# the fragments) keeps the selected tab across refreshes.
@st.fragment(run_every=store.REFRESH_SECONDS)
def live_cities(table_name: str, cities: list[str], hours: int) -> None:
    if not cities:
        state("empty", "Aucune ville sélectionnée", "Choisissez au moins une ville.")
        return
    city_panel(table_name, cities, hours)
    refreshed_caption()


@st.fragment(run_every=store.REFRESH_SECONDS)
def live_sessions(hours: int) -> None:
    sessions_panel(hours)
    refreshed_caption()


MIN_HOURS, MAX_HOURS = 1, 24
ALL_CITIES = "kpi_all_cities"


def city_key(city: str) -> str:
    return f"kpi_city_{city}"


def init_controls() -> None:
    st.session_state.setdefault("kpi_hours", store.reader().config.kpi_hours)
    st.session_state.setdefault(ALL_CITIES, True)
    for city in CITIES:
        st.session_state.setdefault(city_key(city), True)


def shift_hours(delta: int) -> None:
    hours = st.session_state["kpi_hours"] + delta
    st.session_state["kpi_hours"] = min(MAX_HOURS, max(MIN_HOURS, hours))


def toggle_all_cities() -> None:
    for city in CITIES:
        st.session_state[city_key(city)] = st.session_state[ALL_CITIES]


def toggle_city() -> None:
    st.session_state[ALL_CITIES] = all(st.session_state[city_key(c)] for c in CITIES)


def cities_label(cities: list[str]) -> str:
    if len(cities) == len(CITIES):
        return "Toutes les villes"
    if not cities:
        return "Aucune ville"
    return cities[0] if len(cities) == 1 else f"{len(cities)} villes"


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


def city_picker(disabled: bool) -> list[str]:
    """Drop-down menu of checkboxes, with "Toutes les villes" on top."""
    cities = [c for c in CITIES if st.session_state[city_key(c)]]
    with st.container(key="kpi_cities_box", width="content", gap=None):
        field_label("Villes")
        with st.popover(cities_label(cities), icon=":material/location_on:",
                        key="kpi_cities_menu", disabled=disabled):
            st.checkbox("Toutes les villes", key=ALL_CITIES, on_change=toggle_all_cities)
            for city in CITIES:
                st.checkbox(city, key=city_key(city), on_change=toggle_city)
    return cities


CITIES_TAB = ":material/location_city: Villes"
SESSIONS_TAB = ":material/account_balance_wallet: Sessions de portefeuilles"

init_controls()
# The tab bar comes after the controls: its value is the tab selected at the
# previous run (switching tab reruns the page). Sessions ignore the cities
# and the window type.
on_sessions = st.session_state.get("kpi_tab") == SESSIONS_TAB
with st.container(key="kpi_controls", horizontal=True, vertical_alignment="bottom", gap="medium"):
    view = st.segmented_control(
        "Fenêtres", list(VIEWS), format_func=VIEWS.get,
        default=KPI_CITY_10MIN.name, required=True, key="kpi_view", disabled=on_sessions,
    )
    st.space("stretch")
    hours = hours_stepper()
    cities = city_picker(disabled=on_sessions)

cities_tab, sessions_tab = st.tabs([CITIES_TAB, SESSIONS_TAB], key="kpi_tab", on_change="rerun")
with cities_tab:
    live_cities(view, cities, hours)
with sessions_tab:
    live_sessions(hours)
