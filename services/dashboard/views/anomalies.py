"""Anomalies: graph_analysis signals per type, a clickable table and the
subgraph of a case in a dialog."""

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

import store
from contracts import ANOMALY_TYPES, COLLECTOR, SHARED_DEVICE, TRANSFER_CYCLE
from data_access import DataNotAvailable, LakeError
from graph_view import FOCUS_COLOR, WALLET_COLOR, describe, mermaid_code, mermaid_page
from ui import PALETTE, checklist_menu, count_card, state


TYPE_INFO = {
    SHARED_DEVICE: ("Appareil partagé", "smartphone", PALETTE["warning"],
                    "Un même appareil est utilisé par de nombreux portefeuilles."),
    TRANSFER_CYCLE: ("Cycle de transferts", "repeat", PALETTE["violet"],
                     "L'argent circule en boucle entre quelques portefeuilles."),
    COLLECTOR: ("Collecteur", "hand-coins", PALETTE["danger"],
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
        label, icon_name, color, description = TYPE_INFO[anomaly_type]
        with column:
            count_card(label, int((data["anomaly_type"] == anomaly_type).sum()),
                       icon_name, color, description)


SUBGRAPH_HEIGHT = 350


def legend() -> str:
    span = lambda colour, text: f'<b style="color:{colour}">{text}</b>'  # noqa: E731
    return (
        f'<div class="sp-legend">Entité signalée {span(FOCUS_COLOR, "en vert foncé")}, '
        f'portefeuilles membres {span(WALLET_COLOR, "en bleu")} ; chaque flèche cumule '
        "les transactions d'une arête (nombre et montant). Au plus cinq membres sont "
        "affichés, les plus actifs. Un signalement est une piste à examiner, "
        "pas une preuve de fraude.</div>"
    )


def close_case() -> None:
    st.session_state.pop("anomaly_selected", None)


def show_case(row: pd.Series) -> None:
    """Dialog with the subgraph of one case; X or Escape closes it and
    clears the selected row."""

    def body() -> None:
        members, edges = list(row["members"]), list(row["edges"])
        st.caption(f"Détecté le {row['detected_at']:%d/%m/%Y à %H:%M} UTC · "
                   f"score {row['score']:.2f}")
        st.markdown(describe(row["anomaly_type"], row["entity_id"], members, edges))
        # EPIC-06 Mermaid subgraph, natural size, centred.
        with st.container(key="anomaly_subgraph"):
            components.html(mermaid_page(mermaid_code(row)), height=SUBGRAPH_HEIGHT)
        st.html(legend())

    st.dialog(f"{type_label(row['anomaly_type'])} · {row['entity_id']}", width="large",
              on_dismiss=close_case)(body)()


# A click selects one cell; the table is then redrawn under a new key (so the
# same row can be clicked again) with the whole clicked row highlighted, and
# its dialog stays open until it is dismissed.
st.session_state.setdefault("anomaly_table_run", 0)


def table_key() -> str:
    return f"anomaly_table_{st.session_state['anomaly_table_run']}"


def open_clicked_row() -> None:
    cells = st.session_state[table_key()]["selection"]["cells"]
    if cells:
        st.session_state["anomaly_selected"] = cells[0][0]
        st.session_state["anomaly_table_run"] += 1


data = load()
if data is not None:
    summary(data)

    present = [t for t in ANOMALY_TYPES if t in set(data["anomaly_type"])]
    with st.container(horizontal=True, vertical_alignment="bottom"):
        st.space("stretch")
        chosen = checklist_menu(
            "Type d'anomalie", present, key="anomaly_type", all_label="Tous les types",
            icon_name=":material/filter_list:", plural="types",
            format_func=type_label,
        )
    view = data[data["anomaly_type"].isin(chosen)].reset_index(drop=True)

    if view.empty:
        state("empty", "Aucune anomalie", "Aucune anomalie pour les types sélectionnés.")
    else:
        table = view.assign(
            type_label=view["anomaly_type"].map(type_label),
            member_count=view["members"].map(len),
            edge_count=view["edges"].map(len),
        )
        selected = st.session_state.get("anomaly_selected")
        if selected is not None and selected >= len(view):
            selected = None
        highlight = f"background-color: {PALETTE['primary']}1f"
        styled = table.style.apply(
            lambda r: [highlight if r.name == selected else ""] * len(r), axis=1)
        with st.container(border=True, key="anomaly_table_card"):
            st.markdown("**Anomalies détectées**")
            st.caption("Cliquez sur une ligne pour afficher son sous-graphe.")
            st.dataframe(
                styled,
                hide_index=True,
                on_select=open_clicked_row,
                selection_mode="single-cell",
                key=table_key(),
                column_order=["type_label", "entity_id", "score", "member_count",
                              "edge_count", "detected_at"],
                column_config={
                    "type_label": st.column_config.TextColumn("Type"),
                    "entity_id": st.column_config.TextColumn("Entité"),
                    "score": st.column_config.NumberColumn("Score", format="%.2f"),
                    "member_count": st.column_config.NumberColumn("Membres"),
                    "edge_count": st.column_config.NumberColumn("Relations"),
                    "detected_at": st.column_config.DatetimeColumn(
                        "Détecté (UTC)", format="DD/MM/YYYY HH:mm"),
                },
            )
        if selected is not None:
            show_case(view.iloc[selected])
