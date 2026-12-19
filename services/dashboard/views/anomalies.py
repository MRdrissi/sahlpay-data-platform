"""Anomalies: graph_analysis signals, filterable table and subgraph detail."""

import pandas as pd
import streamlit as st

import store
from contracts import (
    ANOMALY_TYPES,
    COLLECTOR,
    SHARED_DEVICE,
    SIMULATED_RULE_VERSION,
    TRANSFER_CYCLE,
)
from data_access import DataNotAvailable, LakeError
from graph_view import to_dot
from ui import PALETTE, integer, section, stat_card, state


TYPE_INFO = {
    SHARED_DEVICE: ("Appareil partagé", "smartphone", PALETTE["warning"], "orange",
                    "Un même appareil est utilisé par de nombreux portefeuilles."),
    TRANSFER_CYCLE: ("Cycle de transferts", "repeat", PALETTE["violet"], "violet",
                     "L'argent circule en boucle entre quelques portefeuilles."),
    COLLECTOR: ("Collecteur", "hand-coins", PALETTE["danger"], "red",
                "Un portefeuille reçoit de nombreux petits transferts."),
}


def type_label(anomaly_type: str) -> str:
    return TYPE_INFO.get(anomaly_type, (anomaly_type,))[0]


def load() -> pd.DataFrame | None:
    try:
        return store.anomalies()
    except DataNotAvailable:
        state(
            "empty", "Aucune anomalie publiée",
            "La table graph_analysis est vide ou absente. "
            "Elle est produite par l'analyse de graphe (EPIC-06, US-28).",
        )
    except LakeError as exc:
        state("error", "Lecture du lac impossible", str(exc))
    return None


def summary(data: pd.DataFrame) -> None:
    columns = st.columns(len(ANOMALY_TYPES))
    for column, anomaly_type in zip(columns, ANOMALY_TYPES):
        label, icon_name, color, _, help_text = TYPE_INFO[anomaly_type]
        count = int((data["anomaly_type"] == anomaly_type).sum())
        with column:
            stat_card(label, integer(count), icon_name, color, help_text)


def detail(row: pd.Series) -> None:
    label, _, _, badge_color, help_text = TYPE_INFO.get(
        row["anomaly_type"], (row["anomaly_type"], "", "", "gray", "")
    )
    members = list(row["members"])
    edges = list(row["edges"])

    with st.container(border=True):
        with st.container(horizontal=True, vertical_alignment="center"):
            st.markdown(f"**{row['entity_id']}**")
            st.badge(label, color=badge_color)
            st.badge("Signal à investiguer", icon=":material/search:", color="gray")
        st.caption(
            f"{help_text} Score {row['score']:g} · {len(members)} membres · "
            f"{len(edges)} relations · règle {row['rule_version']} · "
            f"détecté le {row['detected_at']:%d/%m/%Y %H:%M} UTC"
        )
        st.graphviz_chart(to_dot(row["entity_id"], members, edges), width="stretch")
        st.caption(
            "Portefeuilles en bleu, appareils en orange, commerçants en vert ; "
            "l'entité signalée est entourée d'un trait épais."
        )


section("Signaux de fraude détectés par le graphe", "network")
state(
    "signal", "Signaux à investiguer",
    "Chaque ligne est un motif inhabituel repéré par des règles simples, "
    "pas une preuve de fraude. Une vérification humaine reste nécessaire.",
)

data = load()
if data is not None:
    if (data["rule_version"] == SIMULATED_RULE_VERSION).any():
        st.badge(
            "Données simulées · calculées depuis Silver en attendant l'EPIC-06",
            icon=":material/science:", color="orange",
        )
    summary(data)

    present = [t for t in ANOMALY_TYPES if t in set(data["anomaly_type"])]
    chosen = st.pills(
        "Type d'anomalie", present, selection_mode="multi", default=present,
        format_func=type_label, key="anomaly_types",
    )
    view = data[data["anomaly_type"].isin(chosen or [])].reset_index(drop=True)

    if view.empty:
        state("empty", "Aucune anomalie", "Aucune anomalie pour les types sélectionnés.")
    else:
        table = view.assign(
            type_label=view["anomaly_type"].map(type_label),
            member_count=view["members"].map(len),
            edge_count=view["edges"].map(len),
        )
        selection = st.dataframe(
            table,
            hide_index=True,
            on_select="rerun",
            selection_mode="single-row",
            key="anomaly_table",
            column_order=["type_label", "entity_id", "score", "member_count",
                          "edge_count", "detected_at"],
            column_config={
                "type_label": st.column_config.TextColumn("Type"),
                "entity_id": st.column_config.TextColumn("Entité"),
                "score": st.column_config.NumberColumn("Score", format="%g"),
                "member_count": st.column_config.NumberColumn("Membres"),
                "edge_count": st.column_config.NumberColumn("Relations"),
                "detected_at": st.column_config.DatetimeColumn(
                    "Détecté (UTC)", format="DD/MM/YYYY HH:mm"),
            },
        )
        rows = selection.selection.rows if selection else []
        index = rows[0] if rows else 0
        if not rows:
            st.caption("Sélectionnez une ligne pour voir son sous-graphe ; "
                       "la plus forte est affichée par défaut.")
        section("Sous-graphe", "network")
        detail(view.iloc[index])
