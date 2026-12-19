"""Simulateur: create payments through the backend API (US-30) and move
them through the state machine. The events then flow Kafka -> Silver
-> Gold and appear on the Indicateurs page after a few windows."""

import streamlit as st

from backend_client import BackendClient, BackendError
from contracts import CHANNELS, CITIES, TRANSACTION_STATUSES, TRANSACTION_TYPES
from ui import PALETTE, section, state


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
            st.badge(f"Topic {health.get('topic', '?')}", color="gray")
    return True


def creation_form() -> None:
    with st.container(border=True):
        st.markdown("**Nouveau paiement**")
        tx_type = st.segmented_control(
            "Type", TRANSACTION_TYPES, default="P2M", required=True, key="sim_type",
            format_func={"P2M": "Paiement commerçant (P2M)",
                         "P2P": "Transfert entre portefeuilles (P2P)"}.get,
        )
        with st.form("sim_form", border=False):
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


def change_status(tx_id: str) -> None:
    # Read the selectbox value at click time (not at render time).
    target = st.session_state[f"target_{tx_id}"]
    try:
        updated = client().change_status(tx_id, target)
    except BackendError as exc:
        st.session_state["sim_error"] = (tx_id, target, exc.status, exc.detail)
    else:
        st.session_state["sim_transactions"][tx_id] = updated
        st.session_state.pop("sim_error", None)


def session_transactions() -> None:
    transactions = st.session_state.get("sim_transactions", {})
    section("Paiements créés dans cette session", "receipt")
    if not transactions:
        state("empty", "Aucun paiement", "Créez un paiement pour suivre son cycle de vie.")
        return

    error = st.session_state.get("sim_error")
    if error:
        tx_id, target, status, detail = error
        state("error", f"Transition refusée ({status})", f"{tx_id} → {target} : {detail}")

    for tx in reversed(list(transactions.values())):
        with st.container(border=True, horizontal=True, vertical_alignment="center"):
            st.markdown(f"**{tx['tx_id']}**", width="content")
            st.badge(tx["status"], color=STATUS_COLOR.get(tx["status"], "gray"))
            st.caption(
                f"{tx['type']} · {tx['payer_wallet']} → {tx['payee_id']} · "
                f"{tx['amount_mad']:.2f} MAD · {tx['city']} · {tx['event_time']}"
            )
            st.selectbox(
                "Nouveau statut", [s for s in TRANSACTION_STATUSES if s != tx["status"]],
                key=f"target_{tx['tx_id']}", label_visibility="collapsed", width=170,
            )
            st.button(
                "Appliquer", key=f"apply_{tx['tx_id']}", icon=":material/sync_alt:",
                on_click=change_status, args=(tx["tx_id"],),
            )


section("Simuler des paiements via le backend", "send", PALETTE["primary"])
st.caption(
    "Chaque création ou changement de statut est enregistré dans PostgreSQL puis "
    "publié dans Kafka. Les règles (préfixes, transitions) sont vérifiées par le backend : "
    "un refus est affiché tel quel."
)
if backend_status():
    creation_form()
    session_transactions()
