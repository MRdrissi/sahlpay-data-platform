"""Simulateur: sends random payments through the backend API (US-30), one
or many at once. The events then flow Kafka -> Silver -> Gold and appear
on the Indicateurs page after a few windows."""

import random
from datetime import datetime, timezone
from html import escape

import streamlit as st

from backend_client import BackendClient, BackendError
from charts import CATEGORY_LABELS
from contracts import CHANNELS, CITIES, MERCHANT_CATEGORIES, TRANSACTION_TYPES
from ui import field_label, state


# Payments sent by one click of "Envoyer". The producer writes about 1 200
# events per city and per 10-minute window (20 events/s): 500 at least makes
# a visible cell on the Indicateurs heatmap. The backend takes about 40
# payments/s, so 5 000 (the most) take about 2 minutes. "-" / "+" move by 500.
MIN_BATCH, MAX_BATCH, DEFAULT_BATCH, STEP = 500, 5000, 500, 500
ALL = ""
TYPE_LABELS = {"P2M": "Paiement commerçant (P2M)", "P2P": "Transfert entre portefeuilles (P2P)"}


@st.cache_resource
def client() -> BackendClient:
    return BackendClient()


@st.cache_data(ttl=300, show_spinner=False)
def merchants() -> list[dict]:
    return client().merchants()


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


def random_payment(tx_type: str, shops: list[dict], rng: random.Random,
                   city: str = ALL) -> dict:
    """One payment drawn like the producer does (producer/domain/events.py):
    wallet W-10000..W-19999 and its own device, a P2M takes the city of a
    random merchant (among the targeted ones), a P2P the targeted city or a
    random one, amount 5..5000 MAD."""

    payer = f"W-{rng.randrange(10000, 20000)}"
    if tx_type == "P2M":
        merchant = rng.choice(shops)
        payee, city = merchant["merchant_id"], merchant["city"]
    else:
        payee = f"W-{rng.randrange(10000, 20000)}"
        payee = "W-20000" if payee == payer else payee
        city = city or rng.choice(CITIES)
    return {
        "type": tx_type, "payer_wallet": payer, "payee_id": payee,
        "device_id": "D-" + payer.split("-")[1], "city": city,
        "channel": rng.choice(CHANNELS), "amount_mad": round(rng.uniform(5, 5000), 2),
    }


def shift_count(delta: int) -> None:
    """To the next (or previous) multiple of STEP, within the bounds."""
    count = int(st.session_state["sim_count"])
    step = count // STEP + 1 if delta > 0 else (count - 1) // STEP
    st.session_state["sim_count"] = step * STEP
    clamp_count()


def count_stepper() -> None:
    """[-] count [+], like the Historique control of Indicateurs: "-" is
    disabled at MIN_BATCH and "+" at MAX_BATCH; the count can also be typed, a value
    out of the bounds is brought back by clamp_count (Streamlit would refuse it)."""

    st.session_state.setdefault("sim_count", DEFAULT_BATCH)
    count = int(st.session_state["sim_count"])
    with st.container(key="sim_count_box", width="content", gap=None):
        field_label("Nombre de paiements")
        with st.container(key="sim_count_stepper", horizontal=True, width="content",
                          vertical_alignment="center", gap=None):
            st.button("", icon=":material/remove:", key="sim_count_minus",
                      on_click=shift_count, args=(-1,), disabled=count <= MIN_BATCH)
            st.number_input("Nombre de paiements", step=1, key="sim_count",
                            on_change=clamp_count, label_visibility="collapsed", width=72)
            st.button("", icon=":material/add:", key="sim_count_plus",
                      on_click=shift_count, args=(1,), disabled=count >= MAX_BATCH)


def clamp_count() -> None:
    """A typed count out of MIN_BATCH..MAX_BATCH is brought back to the bound."""
    value = st.session_state.get("sim_count") or MIN_BATCH
    st.session_state["sim_count"] = int(min(MAX_BATCH, max(MIN_BATCH, value)))


def creation_form() -> None:
    with st.container(border=True):
        st.markdown("**Nouvel envoi**")
        tx_type = st.segmented_control("Type", TRANSACTION_TYPES, default="P2M", required=True,
                                       key="sim_type", format_func=TYPE_LABELS.get)
        target = targets(tx_type)
        count_stepper()
        pending = st.session_state.get("sim_pending")
        # Disabled while a send runs: the click only records it, the send
        # happens once the page shows the button disabled.
        st.button("Envoyer", type="primary", icon=":material/send:", key="sim_send",
                  disabled=pending is not None, on_click=ask_send, args=(tx_type, *target))
    if pending is not None:
        send(*pending)
        st.session_state.pop("sim_pending", None)
        st.rerun()


def targets(tx_type: str) -> tuple[str, str]:
    """City and (P2M only) merchant category the payments are sent to;
    ALL lets the draw pick them."""

    left, right, _ = st.columns([1, 1, 1])
    city = left.selectbox("Ville", [ALL, *CITIES], key="sim_city",
                          format_func=lambda c: c or "Toutes les villes")
    category = ALL
    if tx_type == "P2M":
        category = right.selectbox(
            "Catégorie", [ALL, *MERCHANT_CATEGORIES], key="sim_category",
            format_func=lambda c: CATEGORY_LABELS.get(c, c) if c else "Toutes les catégories")
    return city, category


def target_label(city: str, category: str) -> str:
    parts = [city, CATEGORY_LABELS.get(category, category)]
    return ", ".join(p for p in parts if p) or "Toutes"


def ask_send(tx_type: str, city: str, category: str) -> None:
    st.session_state["sim_pending"] = (tx_type, int(st.session_state["sim_count"]),
                                       city, category)


def send(tx_type: str, count: int, city: str = ALL, category: str = ALL) -> None:
    """Creates count random payments of the chosen city and category; stops
    at the first refusal."""

    shops = []
    if tx_type == "P2M":
        try:
            shops = [m for m in merchants()
                     if (not city or m["city"] == city)
                     and (not category or m.get("category") == category)]
        except BackendError as exc:
            st.toast(f"Liste des commerçants indisponible : {exc.detail}",
                     icon=":material/error:", duration="long")
            return
        if not shops:
            st.toast(f"Aucun commerçant pour {target_label(city, category)}",
                     icon=":material/error:", duration="long")
            return
    rng, done = random.Random(), 0
    # One pop-up: "sending", then replaced by the result.
    popup = st.toast(f"Envoi de {count} paiement(s) {tx_type}…", icon=":material/schedule_send:",
                     duration="infinite")
    for _ in range(count):
        try:
            client().create_transaction(random_payment(tx_type, shops, rng, city))
        except BackendError as exc:
            popup.toast(f"Envoi interrompu : {done} paiement(s) envoyé(s) sur {count} "
                        f"({exc.status or 'réseau'} : {exc.detail})", icon=":material/error:",
                        duration="long")
            break
        done += 1
    else:
        popup.toast(f"Envoi réussi : {done} paiement(s) {tx_type}",
                    icon=":material/check_circle:", duration="long")
    st.session_state.setdefault("sim_sends", []).append(
        {"at": datetime.now(timezone.utc), "type": tx_type, "count": count, "sent": done,
         "target": target_label(city, category)})


WIDTHS = [1, 1, 1.4, 1]


def cell(text: str, css: str = "") -> None:
    st.html(f'<div class="sp-cell {css}">{escape(text)}</div>')


def sends() -> None:
    """One line per click on "Envoyer", newest first: time, type, target, number."""

    done = st.session_state.get("sim_sends", [])
    if not done:
        state("empty", "Aucun envoi",
              "Choisissez un type, une cible et un nombre, puis cliquez sur Envoyer.")
        return
    with st.container(border=True, key="sim_table", gap=None):
        with st.container(key="sim_head"):
            for column, label in zip(st.columns(WIDTHS),
                                     ("Heure (UTC)", "Type", "Cible", "Nombre")):
                with column:
                    cell(label, "sp-head")
        for i, item in enumerate(reversed(done)):
            with st.container(key=f"sim_row_{i}"):
                at, kind, target, number = st.columns(WIDTHS)
                with at:
                    cell(f"{item['at']:%H:%M:%S}")
                with kind:
                    cell(item["type"])
                with target:
                    cell(item.get("target", "Toutes"))
                with number:
                    partial = item["sent"] != item["count"]
                    cell(f"{item['sent']} / {item['count']}" if partial else str(item["sent"]),
                         "sp-cell-strong")


CREATE_TAB = ":material/add_card: Création"
SENDS_TAB = ":material/outbox: Envois"

if backend_status():
    create, history = st.tabs([CREATE_TAB, SENDS_TAB], key="sim_tab", on_change="rerun")
    with create:
        creation_form()
    with history:
        sends()
