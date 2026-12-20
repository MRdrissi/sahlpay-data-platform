"""Simulateur: create payments through the backend API (US-30) and move
them through the state machine. The events then flow Kafka -> Silver
-> Gold and appear on the Indicateurs page after a few windows."""

from html import escape

import streamlit as st

from backend_client import BackendClient, BackendError
from contracts import (ALLOWED_TRANSITIONS, CHANNELS, CITIES, TRANSACTION_STATUSES,
                       TRANSACTION_TYPES)
from ui import checklist_menu, field_label, mad, state


STATUS_COLOR = {
    "INITIATED": "blue", "AUTHORIZED": "violet", "COMPLETED": "green",
    "REJECTED": "red", "REVERSED": "orange",
}


@st.cache_resource
def client() -> BackendClient:
    return BackendClient()


@st.cache_data(ttl=300, show_spinner=False)
def merchant_options() -> list[tuple[str, str]]:
    return [(m["merchant_id"], f"{m['merchant_id']} · {m['name']} ({m['city']})")
            for m in client().merchants()]


def backend_status() -> bool:
    try:
        health = client().health()
    except BackendError as exc:
        state("error", "Backend injoignable",
              f"{exc.detail}. Démarrez-le avec « docker compose up -d backend ».")
        return False
    if health.get("status") != "ok":
        state("warning", "Backend dégradé",
              "La base ou Kafka ne répond pas : les créations peuvent échouer.")
    else:
        with st.container(horizontal=True):
            st.badge("Backend connecté", icon=":material/check_circle:", color="green")
            st.badge(f'Topic "{health.get("topic", "?")}"', color="gray")
    return True


# Mock data, until EPIC-06 is fully integrated: each session starts with two
# example payments sent through the backend, so the list is never empty.
# (body, statuses applied after creation)
EXAMPLES = [
    ({"type": "P2M", "payer_wallet": "W-10001", "payee_id": "M-002", "device_id": "D-10001",
      "city": "Casablanca", "channel": "APP", "amount_mad": 125.50},
     ["AUTHORIZED", "COMPLETED"]),
    ({"type": "P2P", "payer_wallet": "W-10002", "payee_id": "W-10003", "device_id": "D-10002",
      "city": "Rabat", "channel": "USSD", "amount_mad": 80.00},
     []),
]


def seed_examples() -> None:
    """Once per session; a backend error leaves the list as it is."""

    if st.session_state.get("sim_seeded"):
        return
    st.session_state["sim_seeded"] = True
    transactions = st.session_state.setdefault("sim_transactions", {})
    try:
        for body, statuses in EXAMPLES:
            tx = client().create_transaction(body)
            for status in statuses:
                tx = client().change_status(tx["tx_id"], status)
            transactions[tx["tx_id"]] = tx
    except BackendError:
        pass


def creation_form() -> None:
    with st.container(border=True):
        st.markdown("**Nouveau paiement**")
        tx_type = st.segmented_control(
            "Type", TRANSACTION_TYPES, default="P2M", required=True, key="sim_type",
            format_func={"P2M": "Paiement commerçant (P2M)",
                         "P2P": "Transfert entre portefeuilles (P2P)"}.get,
        )
        with st.form("sim_form", border=False, enter_to_submit=False):
            left, right = st.columns(2)
            payer = left.text_input("Portefeuille payeur", "W-10001")
            device = right.text_input("Appareil", "D-10001")
            if tx_type == "P2M":
                try:
                    options = dict(merchant_options())
                except BackendError as exc:
                    options = {}
                    st.caption(f"Liste des commerçants indisponible : {exc.detail}")
                payee = left.selectbox(
                    "Commerçant", list(options), format_func=options.get,
                    placeholder="Choisir un commerçant",
                ) if options else left.text_input("Commerçant", "M-001")
            else:
                payee = left.text_input("Portefeuille bénéficiaire", "W-10002")
            city = right.selectbox("Ville", CITIES)
            channel = left.segmented_control("Canal", CHANNELS, default="APP", required=True)
            amount = right.number_input("Montant (MAD)", min_value=0.01, value=125.50,
                                        step=10.0, format="%.2f")
            submitted = st.form_submit_button(
                "Créer le paiement", type="primary", icon=":material/send:",
            )

        if submitted:
            body = {
                "type": tx_type, "payer_wallet": payer.strip(), "payee_id": (payee or "").strip(),
                "device_id": device.strip(), "city": city, "channel": channel,
                "amount_mad": round(float(amount), 2),
            }
            try:
                created = client().create_transaction(body)
            except BackendError as exc:
                state("error", f"Refusé par le backend ({exc.status or 'réseau'})", exc.detail)
            else:
                st.session_state.setdefault("sim_transactions", {})[created["tx_id"]] = created
                st.toast(f"{created['tx_id']} créé (INITIATED)", icon=":material/check_circle:")


def change_status(tx_id: str, target: str) -> None:
    try:
        updated = client().change_status(tx_id, target)
    except BackendError as exc:
        st.session_state["sim_error"] = (tx_id, target, exc.status, exc.detail)
    else:
        st.session_state["sim_transactions"][tx_id] = updated
        st.session_state.pop("sim_error", None)


PAGE_SIZE = 5
# Sortable columns: field -> header. The default order is newest first.
SORTABLE = {
    "tx_id": "Transaction", "type": "Type", "payer_wallet": "Payeur", "payee_id": "Bénéficiaire",
    "amount_mad": "Montant", "city": "Ville", "channel": "Canal",
    "status": "Statut", "event_time": "Créé",
}
# Relative widths of the columns.
WIDTHS = [1.45, .55, 1, 1.05, 1.1, 1.05, .65, 1.35, 1]
FILTERS = [  # label, field, options, all label, plural
    ("Type", "type", TRANSACTION_TYPES, "Tous les types", "types"),
    ("Statut", "status", TRANSACTION_STATUSES, "Tous les statuts", "statuts"),
    ("Ville", "city", CITIES, "Toutes les villes", "villes"),
    ("Canal", "channel", CHANNELS, "Tous les canaux", "canaux"),
]
SEARCHED = ("tx_id", "payer_wallet", "payee_id", "device_id")


def sort_key(field: str):
    if field == "status":
        return lambda tx: TRANSACTION_STATUSES.index(tx["status"])
    if field == "amount_mad":
        return lambda tx: float(tx["amount_mad"])
    return lambda tx: str(tx[field])


def sort_by(field: str) -> None:
    current, ascending = st.session_state.get("sim_sort", ("event_time", False))
    st.session_state["sim_sort"] = (field, not ascending if field == current else True)


def turn_page(delta: int) -> None:
    st.session_state["sim_page"] += delta


def filters() -> tuple[dict, str]:
    chosen = {}
    with st.container(key="sim_filters", horizontal=True, vertical_alignment="bottom"):
        for label, field, options, all_label, plural in FILTERS:
            chosen[field] = checklist_menu(
                label, list(options), key=f"sim_f_{field}", all_label=all_label,
                icon_name=":material/filter_list:", plural=plural)
        st.space("stretch")
        with st.container(key="sim_query_box", width=300, gap=None):
            field_label("Identifiant")
            # Filters while typing (after a short pause), on any part of an id.
            query = st.text_input("Identifiant", key="sim_query", label_visibility="collapsed",
                                  placeholder="Transaction, portefeuille, appareil…",
                                  icon=":material/search:", live=True)
    return chosen, query.strip().lower()


def visible(transactions: list[dict], chosen: dict, query: str) -> list[dict]:
    rows = [tx for tx in transactions
            if all(tx[field] in values for field, values in chosen.items())
            and (not query or any(query in str(tx[f]).lower() for f in SEARCHED))]
    field, ascending = st.session_state.get("sim_sort", ("event_time", False))
    return sorted(rows, key=sort_key(field), reverse=not ascending)


def created(event_time) -> str:
    """2026-12-20T15:09:00Z -> 20/12 15:09."""
    text = str(event_time)
    return f"{text[8:10]}/{text[5:7]} {text[11:16]}"


def cell(text: str, strong: bool = False) -> None:
    st.html(f'<div class="sp-cell{" sp-cell-strong" if strong else ""}" title="{escape(text)}">'
            f"{escape(text)}</div>")


def header() -> None:
    field_now, ascending = st.session_state.get("sim_sort", ("event_time", False))
    with st.container(key="sim_head"):
        columns = st.columns(WIDTHS, vertical_alignment="center", gap="small")
        for column, (field, label) in zip(columns, SORTABLE.items()):
            icon = (":material/arrow_upward:" if ascending else ":material/arrow_downward:"
                    ) if field == field_now else None
            column.button(label, key=f"sim_sort_{field}", type="tertiary", icon=icon,
                          icon_position="right", on_click=sort_by, args=(field,))


def row(tx: dict) -> None:
    with st.container(key=f"sim_row_{tx['tx_id']}"):
        columns = st.columns(WIDTHS, vertical_alignment="center", gap="small")
        with columns[0]:
            cell(tx["tx_id"], strong=True)
        with columns[1]:
            cell(tx["type"])
        with columns[2]:
            cell(tx["payer_wallet"])
        with columns[3]:
            cell(tx["payee_id"])
        with columns[4]:
            cell(mad(float(tx["amount_mad"])))
        with columns[5]:
            cell(tx["city"])
        with columns[6]:
            cell(tx["channel"])
        with columns[7]:
            status_cell(tx)
        with columns[8]:
            cell(created(tx["event_time"]))


def ask_confirmation(tx: dict, target: str) -> None:
    st.session_state["sim_confirm"] = (tx["tx_id"], tx["status"], target)
    # New menu keys: the open menu is redrawn closed, under the dialog.
    st.session_state["sim_menus"] = st.session_state.get("sim_menus", 0) + 1


def cancel_confirmation() -> None:
    st.session_state.pop("sim_confirm", None)


def status_cell(tx: dict) -> None:
    """The current status, in its colour. A final status is a plain badge;
    otherwise clicking it lists the allowed transitions, which ask for a
    confirmation before being applied."""

    status, targets = tx["status"], ALLOWED_TRANSITIONS.get(tx["status"], ())
    if not targets:
        st.badge(status, color=STATUS_COLOR.get(status, "gray"))
        return
    menus = st.session_state.get("sim_menus", 0)
    with st.popover(status, key=f"sim_status_{status}_{tx['tx_id']}_{menus}"):
        for target in targets:
            st.button(target, key=f"sim_to_{tx['tx_id']}_{target}", type="tertiary",
                      on_click=ask_confirmation, args=(tx, target))


def confirmation() -> None:
    """Small centred dialog; the change cannot be undone."""

    tx_id, current, target = st.session_state["sim_confirm"]

    def body() -> None:
        st.markdown(f"Passer **{tx_id}** de **{current}** à **{target}** ?")
        st.caption("Ce changement est irréversible.")
        with st.container(horizontal=True, horizontal_alignment="right"):
            if st.button("Annuler", key="sim_confirm_no"):
                cancel_confirmation()
                st.rerun()
            if st.button("Confirmer", key="sim_confirm_yes", type="primary"):
                cancel_confirmation()
                change_status(tx_id, target)
                st.rerun()

    st.dialog("Changer le statut", width="small", on_dismiss=cancel_confirmation)(body)()


def current_page(total: int) -> tuple[int, int]:
    pages = max(1, -(-total // PAGE_SIZE))
    page = min(max(1, st.session_state.get("sim_page", 1)), pages)
    st.session_state["sim_page"] = page
    return page, pages


def pager(page: int, pages: int, total: int) -> None:
    first = (page - 1) * PAGE_SIZE
    with st.container(horizontal=True, vertical_alignment="center", key="sim_pager"):
        st.caption(f"{first + 1}–{min(first + PAGE_SIZE, total)} sur {total} paiement(s)")
        st.space("stretch")
        with st.container(horizontal=True, vertical_alignment="center", width="content",
                          gap="small"):
            st.button("", icon=":material/chevron_left:", key="sim_prev", disabled=page == 1,
                      on_click=turn_page, args=(-1,))
            st.html(f'<span class="sp-page">Page {page} / {pages}</span>', width="content")
            st.button("", icon=":material/chevron_right:", key="sim_next",
                      disabled=page == pages, on_click=turn_page, args=(1,))


def session_transactions() -> None:
    transactions = list(st.session_state.get("sim_transactions", {}).values())
    if not transactions:
        state("empty", "Aucun paiement", "Créez un paiement pour suivre son cycle de vie.")
        return

    error = st.session_state.get("sim_error")
    if error:
        tx_id, target, status, detail = error
        state("error", f"Transition refusée ({status})", f"{tx_id} → {target} : {detail}")

    chosen, query = filters()
    # A new filter or sort goes back to the first page; a status change
    # or a page turn keeps the current one.
    signature = (tuple((f, tuple(v)) for f, v in chosen.items()), query,
                 st.session_state.get("sim_sort"))
    if st.session_state.get("sim_signature") != signature:
        st.session_state["sim_signature"] = signature
        st.session_state["sim_page"] = 1

    rows = visible(transactions, chosen, query)
    if not rows:
        state("empty", "Aucun paiement", "Aucun paiement ne correspond aux filtres.")
        return
    page, pages = current_page(len(rows))
    first = (page - 1) * PAGE_SIZE
    with st.container(border=True, key="sim_table", gap=None):
        header()
        for tx in rows[first:first + PAGE_SIZE]:
            row(tx)
    pager(page, pages, len(rows))
    if st.session_state.get("sim_confirm"):
        confirmation()


CREATE_TAB = ":material/add_card: Création"
PAYMENTS_TAB = ":material/receipt_long: Paiements de cette session"

if backend_status():
    seed_examples()
    create, payments = st.tabs([CREATE_TAB, PAYMENTS_TAB], key="sim_tab", on_change="rerun")
    with create:
        creation_form()
    with payments:
        session_transactions()
