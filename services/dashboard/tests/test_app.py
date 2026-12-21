"""ST-33-03 / ST-33-04: the app starts and its pages render, with
streamlit.testing.v1.AppTest (no browser)."""

from pathlib import Path

from streamlit.testing.v1 import AppTest

import re

import backend_client
import streamlit as st
from contracts import CITIES
from data_access import LakeError


TIMEOUT = 60
APP = str(Path(__file__).resolve().parents[1] / "app.py")


def page_text(at: AppTest) -> str:
    parts = [m.value for m in at.markdown] + [c.value for c in at.caption]
    parts += [str(getattr(e, "proto", "")) for e in at.get("html")]
    return "\n".join(parts)


def run(page: str | None = None) -> AppTest:
    at = AppTest.from_file(APP, default_timeout=TIMEOUT).run()
    if page:
        at.switch_page(f"views/{page}.py").run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def test_app_starts_in_fixture_mode_on_kpi_page(app_env):
    at = run()
    text = page_text(at)
    assert "Temps réel" in text
    assert "activité des paiements par ville" in text
    assert "Événements" in text and "Taux de rejet" in text
    assert "dernière fenêtre close à 12:00 UTC" in text
    assert [t.label.rsplit(": ", 1)[-1] for t in at.tabs] == [
        "Villes", "Catégories", "Portefeuilles"]
    # Cards over the whole history, the windows only change the charts.
    assert "Ville principale" in text and "sur 6 h" in text
    assert "Événements par ville" in text
    # The history length is a badge on the amount chart only.
    assert re.search(r"sp-chart-title.*Montant par ville<span class=.*sp-title-badge.*6 h</span>",
                     text)


def test_kpi_sliding_view_and_city_filter(app_env):
    at = run()
    for city in CITIES:
        if city != "Rabat":
            at.checkbox(key=f"kpi_city_{city}").uncheck().run()
    at.segmented_control(key="kpi_view").set_value("sliding").run()
    assert not at.exception
    assert "1 ville(s)" in page_text(at)


def test_kpi_hours_stepper_stays_within_bounds(app_env):
    at = run()
    start = at.session_state["kpi_hours"]
    at.button(key="kpi_hours_plus").click().run()
    assert at.session_state["kpi_hours"] == start + 1
    at.session_state["kpi_hours"] = 1
    at.run()
    assert at.button(key="kpi_hours_minus").disabled


def test_all_cities_box_follows_individual_cities(app_env):
    at = run()
    at.checkbox(key="kpi_city_Rabat").uncheck().run()
    assert not at.checkbox(key="kpi_city_all").value
    at.checkbox(key="kpi_city_all").check().run()
    assert at.checkbox(key="kpi_city_Rabat").value


def test_city_selection_is_never_empty(app_env):
    at = run()
    at.checkbox(key="kpi_city_all").uncheck().run()  # clearing "all" selects all
    assert all(at.checkbox(key=f"kpi_city_{c}").value for c in CITIES)
    for city in CITIES:
        at.checkbox(key=f"kpi_city_{city}").uncheck().run()  # the last one selects all
    assert at.checkbox(key="kpi_city_all").value
    assert all(at.checkbox(key=f"kpi_city_{c}").value for c in CITIES)


def test_anomalies_page_shows_counts_and_table(app_env):
    at = run("anomalies")
    text = page_text(at)
    assert "Appareil partagé" in text and "Cycle de transferts" in text and "Collecteur" in text
    assert "Signaux à investiguer" not in text and "Données simulées" not in text
    assert len(at.dataframe[0].value) == 4
    assert "Analyse batch" in text
    assert "Structures inhabituelles détectées dans le graphe" in text
    assert not at.get("iframe")  # the subgraph opens on click only


def test_selected_row_opens_its_subgraph(app_env):
    at = run("anomalies")
    at.session_state["anomaly_selected"] = 0
    at.run()
    frame = at.get("iframe")[0].proto
    assert "flowchart LR" in frame.srcdoc and "mermaid.min.js" in frame.srcdoc
    assert "en boucle" in frame.srcdoc and "Détecté le" in frame.srcdoc  # first row: the W-88101 transfer cycle


def test_anomaly_type_filter(app_env):
    at = run("anomalies")
    at.checkbox(key="anomaly_type_shared_device").uncheck().run()
    at.checkbox(key="anomaly_type_transfer_cycle").uncheck().run()
    assert list(at.dataframe[0].value["anomaly_type"]) == ["collector"]


def test_empty_lake_shows_empty_states(tmp_path, monkeypatch, app_env):
    monkeypatch.setenv("DASHBOARD_LAKE_ROOT", str(tmp_path))
    assert "Aucun indicateur publié" in page_text(run())
    assert "Aucune anomalie publiée" in page_text(run("anomalies"))


def test_lake_error_shows_error_state(monkeypatch, app_env):
    import data_access

    def broken(self, *args, **kwargs):
        raise LakeError("graph_analysis breaks the contract: missing column score")

    monkeypatch.setattr(data_access.LakeReader, "anomalies", broken)
    text = page_text(run("anomalies"))
    assert "Lecture du lac impossible" in text
    assert "missing column score" in text


def test_simulator_without_backend_shows_error(app_env):
    text = page_text(run("simulator"))
    assert "Backend injoignable" in text


class FakeBackend:
    """In-memory stand-in for the backend REST API."""

    def __init__(self):
        self.created = []

    def health(self, _client):
        return {"status": "ok", "topic": "transactions"}

    def merchants(self, _client, limit=500):
        return [{"merchant_id": "M-002", "name": "Merchant 002", "city": "Casablanca"}]

    def create_transaction(self, _client, data):
        tx = {**data, "tx_id": f"TX-{len(self.created) + 1}", "status": "INITIATED",
              "event_time": "2026-12-19T21:00:00Z"}
        self.created.append(tx)
        return dict(tx)

    def change_status(self, _client, tx_id, status):
        tx = next(t for t in self.created if t["tx_id"] == tx_id)
        tx["status"] = status
        return dict(tx)


def fake_backend(monkeypatch) -> FakeBackend:
    fake = FakeBackend()
    for name in ("health", "merchants", "create_transaction", "change_status"):
        monkeypatch.setattr(backend_client.BackendClient, name,
                            lambda self, *a, _f=getattr(fake, name), **k: _f(self, *a, **k))
    st.cache_data.clear()  # merchants() is cached across the tests
    return fake


def test_simulator_sends_random_payments_of_the_chosen_type(app_env, monkeypatch):
    fake = fake_backend(monkeypatch)
    at = run("simulator")
    assert [t.label.rsplit(": ", 1)[-1] for t in at.tabs] == ["Création", "Envois"]
    assert 'Topic "transactions"' in page_text(at)
    assert fake.created == [] and "Aucun envoi" in page_text(at)
    at.button(key="sim_send").click().run()
    assert len(fake.created) == 500
    # Random fields: the merchant gives its city, payers and amounts vary.
    assert {(t["type"], t["payee_id"], t["city"]) for t in fake.created} == {
        ("P2M", "M-002", "Casablanca")}
    assert len({t["payer_wallet"] for t in fake.created}) > 1
    assert len({t["amount_mad"] for t in fake.created}) > 1
    assert all(t["device_id"] == "D-" + t["payer_wallet"][2:] for t in fake.created)
    at.segmented_control(key="sim_type").set_value("P2P").run()
    at.button(key="sim_send").click().run()
    p2p = fake.created[500:]
    assert len(p2p) == 500 and all(t["payee_id"].startswith("W-") for t in p2p)
    assert all(t["payee_id"] != t["payer_wallet"] for t in p2p)
    # One line per send, newest first: time, type, number.
    rows = re.findall(r'sp-cell[^"]*\\">(P2[MP])</div>.*?sp-cell[^"]*\\">([^<]+)</div>'
                      r'.*?sp-cell-strong\\">(\d+)<', page_text(at), re.S)
    assert rows == [("P2P", "Toutes", "500"), ("P2M", "Toutes", "500")]


def test_simulator_targets_a_city_or_a_category(app_env, monkeypatch):
    monkeypatch.setattr(FakeBackend, "merchants", lambda self, _c, limit=500: [
        {"merchant_id": "M-001", "name": "A", "city": "Rabat", "category": "epicerie"},
        {"merchant_id": "M-002", "name": "B", "city": "Casablanca", "category": "carburant"},
        {"merchant_id": "M-003", "name": "C", "city": "Rabat", "category": "carburant"}])
    fake = fake_backend(monkeypatch)
    at = run("simulator")
    at.selectbox(key="sim_category").set_value("carburant").run()
    at.button(key="sim_send").click().run()
    assert {t["payee_id"] for t in fake.created} == {"M-002", "M-003"}
    at.selectbox(key="sim_city").set_value("Rabat").run()
    at.button(key="sim_send").click().run()
    assert {(t["payee_id"], t["city"]) for t in fake.created[500:1000]} == {("M-003", "Rabat")}
    # P2P: the city only (no category).
    at.segmented_control(key="sim_type").set_value("P2P").run()
    assert [s.key for s in at.selectbox] == ["sim_city"]
    at.button(key="sim_send").click().run()
    assert {t["city"] for t in fake.created[1000:]} == {"Rabat"} and len(fake.created) == 1500


def test_payment_count_is_kept_within_its_bounds(app_env, monkeypatch):
    fake_backend(monkeypatch)
    at = run("simulator")
    # Starts at 500 ("-" disabled); "-" / "+" move to the previous / next 500.
    assert at.number_input(key="sim_count").value == 500
    assert at.button(key="sim_count_minus").disabled
    at.number_input(key="sim_count").set_value(1200).run()
    at.button(key="sim_count_plus").click().run()
    assert at.number_input(key="sim_count").value == 1500
    at.button(key="sim_count_minus").click().run()
    assert at.number_input(key="sim_count").value == 1000
    at.number_input(key="sim_count").set_value(4800).run()
    at.button(key="sim_count_plus").click().run()
    assert at.number_input(key="sim_count").value == 5000
    assert at.button(key="sim_count_plus").disabled
    at.number_input(key="sim_count").set_value(9000).run()
    assert at.number_input(key="sim_count").value == 5000
    at.number_input(key="sim_count").set_value(20).run()
    assert at.number_input(key="sim_count").value == 500


def test_sidebar_lists_the_three_pages(app_env):
    at = run("anomalies")
    links = [link.proto.label for link in at.sidebar.get("page_link")]
    assert links == ["Indicateurs", "Anomalies", "Simulateur"]


def test_sessions_tab_has_no_filter_and_no_window_type(app_env):
    at = run()
    at.session_state["kpi_tab"] = ":material/account_balance_wallet: Portefeuilles"
    at.run()
    assert not at.get("popover")
    assert at.segmented_control(key="kpi_view").disabled
    assert len(at.dataframe) == 1  # wallet sessions
    text = page_text(at)
    assert "Sessions répétées" in text and "Session la plus active" in text


def test_categories_tab_filters_categories_with_both_window_types(app_env):
    at = run()
    at.session_state["kpi_tab"] = ":material/storefront: Catégories"
    at.run()
    text = page_text(at)
    assert "Paiements commerçants" in text and "Catégorie principale" in text
    assert "Événements par catégorie" in text
    assert not at.segmented_control(key="kpi_view").disabled
    for category in ("carburant", "telecom", "restauration", "pharmacie", "e-commerce"):
        at.checkbox(key=f"kpi_category_{category}").uncheck().run()
    at.segmented_control(key="kpi_view").set_value("sliding").run()
    assert not at.exception
    assert "1 catégorie(s)" in page_text(at) and "Épicerie" in page_text(at)
