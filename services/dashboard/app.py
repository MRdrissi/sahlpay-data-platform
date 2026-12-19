"""SahlPay Analytics: Streamlit dashboard of the Gold KPIs and graph
anomalies (US-33).

    streamlit run app.py      (from services/dashboard)
"""

import streamlit as st

import store
from ui import app_header, apply_theme


st.set_page_config(
    page_title="SahlPay Analytics",
    layout="wide",
    initial_sidebar_state="collapsed",
)
apply_theme()

pages = [
    st.Page("views/kpi.py", title="Indicateurs", url_path="kpi", default=True),
    st.Page("views/anomalies.py", title="Anomalies", url_path="anomalies"),
    st.Page("views/simulator.py", title="Simulateur", url_path="simulateur"),
]
page = st.navigation(pages, position="top")

app_header(store.source_label())
page.run()
