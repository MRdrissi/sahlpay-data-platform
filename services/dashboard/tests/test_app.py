"""ST-33-03 / ST-33-04: the app starts and its pages render, with
streamlit.testing.v1.AppTest (no browser)."""

from pathlib import Path

from streamlit.testing.v1 import AppTest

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
    assert "fixtures locales" in text
    assert "activité des paiements par ville" in text
    assert "Événements" in text and "Taux de rejet" in text
    assert len(at.dataframe) == 1  # wallet sessions
    assert [t.label.rsplit(": ", 1)[-1] for t in at.tabs] == [
        "Villes", "Sessions de portefeuilles"]


def test_kpi_sliding_view_and_city_filter(app_env):
    at = run()
    at.checkbox(key="kpi_city_all").uncheck().run()
    at.checkbox(key="kpi_city_Rabat").check().run()
    at.segmented_control(key="kpi_view").set_value("kpi_city_sliding").run()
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


def test_kpi_without_city_shows_empty_state(app_env):
    at = run()
    at.checkbox(key="kpi_city_all").uncheck().run()
    assert "Aucune ville sélectionnée" in page_text(at)


def test_anomalies_page_shows_counts_and_table(app_env):
    at = run("anomalies")
    text = page_text(at)
    assert "Appareil partagé" in text and "Cycle de transferts" in text and "Collecteur" in text
    assert "Signaux à investiguer" not in text and "Données simulées" not in text
    assert len(at.dataframe[0].value) == 4
    assert not at.get("graphviz_chart")  # the subgraph opens on click only


def test_selected_row_opens_its_subgraph(app_env):
    at = run("anomalies")
    at.session_state["anomaly_selected"] = 0
    at.run()
    assert at.get("graphviz_chart")
    assert "en boucle" in page_text(at)  # first row: the W-88101 transfer cycle


def test_anomaly_type_filter(app_env):
    at = run("anomalies")
    at.checkbox(key="anomaly_type_all").uncheck().run()
    at.checkbox(key="anomaly_type_collector").check().run()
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


def test_sidebar_lists_the_three_pages(app_env):
    at = run("anomalies")
    links = [link.proto.label for link in at.sidebar.get("page_link")]
    assert links == ["Indicateurs", "Anomalies", "Simulateur"]


def test_city_and_window_filters_are_disabled_on_sessions_tab(app_env):
    at = run()
    popover = lambda: at.get("popover")[0].proto.popover  # noqa: E731
    assert not popover().disabled
    at.session_state["kpi_tab"] = ":material/account_balance_wallet: Sessions de portefeuilles"
    at.run()
    assert popover().disabled
    assert at.segmented_control(key="kpi_view").disabled
