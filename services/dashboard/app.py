"""SahlPay Analytics: Streamlit dashboard of the Gold KPIs and graph
anomalies (US-33).

    streamlit run app.py      (from services/dashboard)
"""

import streamlit as st

import store
from ui import app_header, apply_theme, sidebar


st.set_page_config(
    page_title="SahlPay Analytics",
    layout="wide",
    initial_sidebar_state="expanded",
)
apply_theme()

# (page, Lucide icon of the sidebar link)
entries = [
    (st.Page("views/kpi.py", title="Indicateurs", url_path="kpi", default=True), "chart-line"),
    (st.Page("views/anomalies.py", title="Anomalies", url_path="anomalies"), "network"),
    (st.Page("views/simulator.py", title="Simulateur", url_path="simulateur"), "send"),
]
page = st.navigation([page for page, _ in entries], position="hidden")
sidebar(entries, page)

app_header(store.source_label())
page.run()
