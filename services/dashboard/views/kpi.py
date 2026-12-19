"""Indicateurs: Gold KPIs by city (tumbling and sliding) and wallet sessions."""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import store
from contracts import CITIES, KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS
from data_access import DataNotAvailable, LakeError
from ui import CITY_COLORS, PALETTE, integer, mad, percent, section, stat_card, state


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

    left, right = st.columns([3, 2], gap="medium")
    with left:
        with st.container(border=True):
            st.markdown("**Événements par ville**")
            series = data.pivot_table(
                index="window_start", columns="city", values="event_count", aggfunc="sum"
            ).sort_index()
            st.line_chart(
                series, color=CITY_COLORS[:len(series.columns)],
                x_label="Début de fenêtre (UTC)", y_label="Événements", height=320,
            )
    with right:
        with st.container(border=True):
            st.markdown("**Montant par ville, dernière fenêtre**")
            by_city = latest.groupby("city", as_index=False)["total_mad"].sum()
            st.bar_chart(
                by_city, x="city", y="total_mad", color=PALETTE["amount"],
                horizontal=True, sort="-total_mad",
                x_label="MAD", y_label="", height=320,
            )

    with st.container(border=True):
        st.markdown("**Taux de rejet global (%)**")
        overall = data.groupby("window_start")[["rejected_count", "event_count"]].sum()
        rate = (overall["rejected_count"] * 100 / overall["event_count"]).rename("Taux de rejet")
        st.area_chart(rate, color=PALETTE["danger"], x_label="Début de fenêtre (UTC)",
                      y_label="%", height=200)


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

    top = data.sort_values(["event_count", "total_mad"], ascending=False).head(15)
    top = top.assign(duration_min=top["session_duration_seconds"] / 60)
    st.dataframe(
        top,
        hide_index=True,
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


@st.fragment(run_every=store.REFRESH_SECONDS)
def live_panels(table_name: str, cities: list[str], hours: int) -> None:
    city_panel(table_name, cities, hours)
    section("Sessions de portefeuilles les plus actives", "wallet")
    sessions_panel(hours)
    st.caption(
        f"Mis à jour à {datetime.now(timezone.utc):%H:%M:%S} UTC · "
        f"actualisation automatique toutes les {store.REFRESH_SECONDS} s"
    )


section("Activité par ville", "chart-line")

controls = st.columns([3, 4, 2], vertical_alignment="bottom")
view = controls[0].segmented_control(
    "Fenêtres", list(VIEWS), format_func=VIEWS.get,
    default=KPI_CITY_10MIN.name, required=True, key="kpi_view",
)
cities = controls[1].multiselect(
    "Villes", list(CITIES), default=list(CITIES), key="kpi_cities",
    placeholder="Choisir des villes",
)
hours = controls[2].slider(
    "Historique (heures)", 1, 24, store.reader().config.kpi_hours, key="kpi_hours",
)

if not cities:
    state("empty", "Aucune ville sélectionnée", "Choisissez au moins une ville.")
else:
    live_panels(view, cities, hours)
