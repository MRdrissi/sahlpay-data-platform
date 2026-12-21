"""ST-33-03 / ST-33-04: the app starts and its pages render, with
streamlit.testing.v1.AppTest (no browser)."""

from pathlib import Path

from streamlit.testing.v1 import AppTest

import re

import backend_client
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
        "Villes", "Catégories", "Sessions de portefeuilles"]
    # Cards over the whole history, the windows only change the charts.
    assert "Ville principale" in text and "sur 6 h" in text
    assert "Événements par ville" in text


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
    return fake


def test_simulator_creates_payments_only_on_request(app_env, monkeypatch):
    fake = fake_backend(monkeypatch)
    at = run("simulator")
    assert [t.label.rsplit(": ", 1)[-1] for t in at.tabs] == [
        "Création", "Paiements de cette session"]
    assert 'Topic "transactions"' in page_text(at)
    assert fake.created == [] and "Aucun paiement" in page_text(at)
    at.button(key="FormSubmitter:sim_form-Créer le paiement").click().run()
    assert [(t["type"], t["status"]) for t in fake.created] == [("P2M", "INITIATED")]


def test_status_changes_after_confirmation_only(app_env, monkeypatch):
    fake = fake_backend(monkeypatch)
    fake.created = [payment(1, tx_id="TX-1", status="COMPLETED"),
                    payment(2, tx_id="TX-2", type="P2P", payee_id="W-00003")]
    at = simulator_with([dict(t) for t in fake.created], monkeypatch, health=False)
    # Only the allowed transitions are offered, from the status itself.
    assert sorted(transitions(at)) == ["sim_to_TX-1_REVERSED", "sim_to_TX-2_AUTHORIZED",
                                       "sim_to_TX-2_REJECTED"]
    # Nothing changes before the confirmation; cancelling keeps the status.
    at.button(key="sim_to_TX-2_REJECTED").click().run()
    at.button(key="sim_confirm_no").click().run()
    assert fake.created[1]["status"] == "INITIATED"
    at.button(key="sim_to_TX-1_REVERSED").click().run()
    assert fake.created[0]["status"] == "COMPLETED"
    at.button(key="sim_confirm_yes").click().run()
    assert fake.created[0]["status"] == "REVERSED"


def test_sidebar_lists_the_three_pages(app_env):
    at = run("anomalies")
    links = [link.proto.label for link in at.sidebar.get("page_link")]
    assert links == ["Indicateurs", "Anomalies", "Simulateur"]


def test_sessions_tab_has_no_filter_and_no_window_type(app_env):
    at = run()
    at.session_state["kpi_tab"] = ":material/account_balance_wallet: Sessions de portefeuilles"
    at.run()
    assert not at.get("popover")
    assert at.segmented_control(key="kpi_view").disabled
    assert len(at.dataframe) == 1  # wallet sessions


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


def payment(i: int, **fields) -> dict:
    return {"tx_id": f"TX-{i:02d}", "type": "P2M", "payer_wallet": f"W-{i:05d}",
            "payee_id": "M-002", "device_id": "D-1", "city": "Rabat", "channel": "APP",
            "amount_mad": 10 * i, "status": "INITIATED",
            "event_time": f"2026-12-19T21:{i:02d}:00Z", **fields}


def simulator_with(payments: list[dict], monkeypatch, health: bool = True) -> AppTest:
    if health:
        monkeypatch.setattr(backend_client.BackendClient, "health",
                            lambda self: {"status": "ok", "topic": "transactions"})
    at = AppTest.from_file(APP, default_timeout=TIMEOUT)
    at.session_state["sim_transactions"] = {p["tx_id"]: p for p in payments}
    at.run()
    at.switch_page("views/simulator.py").run()
    return at


def transitions(at: AppTest) -> list[str]:
    return [b.key for b in at.button if (b.key or "").startswith("sim_to_")]


def shown(at: AppTest) -> list[str]:
    """Transaction ids of the table rows, in order."""
    return re.findall(r'sp-cell-strong\\" title=\\"(TX-\w+)', page_text(at))


def test_payments_are_paginated_sorted_and_filtered(app_env, monkeypatch):
    at = simulator_with([payment(i) for i in range(1, 8)], monkeypatch)
    assert shown(at) == ["TX-07", "TX-06", "TX-05", "TX-04", "TX-03"]  # newest first
    at.button(key="sim_next").click().run()
    assert shown(at) == ["TX-02", "TX-01"]
    # A new sort goes back to page 1: amounts ascending.
    at.button(key="sim_sort_amount_mad").click().run()
    assert shown(at) == ["TX-01", "TX-02", "TX-03", "TX-04", "TX-05"]
    at.button(key="sim_sort_amount_mad").click().run()
    assert shown(at)[0] == "TX-07"
    at.button(key="sim_next").click().run()
    # Searching an id keeps the sort and goes back to page 1.
    at.text_input(key="sim_query").input("w-0000").run()
    assert shown(at) == ["TX-07", "TX-06", "TX-05", "TX-04", "TX-03"]
    at.text_input(key="sim_query").input("tx-02").run()
    assert shown(at) == ["TX-02"]


def test_status_filter_and_final_statuses(app_env, monkeypatch):
    at = simulator_with([payment(1), payment(2, status="REJECTED")], monkeypatch)
    at.checkbox(key="sim_f_status_INITIATED").uncheck().run()
    assert shown(at) == ["TX-02"]
    assert transitions(at) == []  # REJECTED is final: no status change offered
