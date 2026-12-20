"""SahlPay Analytics: Streamlit dashboard of the Gold KPIs and graph
anomalies (US-33).

    streamlit run app.py      (from services/dashboard)
"""

import streamlit as st

import store
from ui import apply_theme, page_header, sidebar


st.set_page_config(
    page_title="SahlPay Analytics",
    layout="wide",
    initial_sidebar_state="expanded",
)
apply_theme()

# (page, Lucide icon of the sidebar link and of the page title)
entries = [
    (st.Page("views/kpi.py", title="Indicateurs", url_path="kpi", default=True), "chart-line"),
    (st.Page("views/anomalies.py", title="Anomalies", url_path="anomalies"), "network"),
    (st.Page("views/simulator.py", title="Simulateur", url_path="simulateur"), "send"),
]
# Title shown at the top of each page, keyed by url_path ("" = default page).
HEADINGS = {
    "": "Suivre l'activité des paiements par ville",
    "anomalies": "Structures inhabituelles détectées dans le graphe",
    "simulateur": "Simuler des paiements via le backend",
}
# Processing mode of each page (CdC: streaming KPIs, batch graph analysis),
# with its Lucide icon.
TAGS = {
    "": ("Temps réel · Structured Streaming", "radio"),
    "anomalies": ("Analyse batch · GraphFrames", "layers"),
    "simulateur": ("API REST · PostgreSQL → Kafka", "send"),
}
page = st.navigation([page for page, _ in entries], position="hidden")
sidebar(entries, page)

icons = {p.url_path: icon_name for p, icon_name in entries}
page_header(HEADINGS[page.url_path], icons[page.url_path], *TAGS[page.url_path])
page.run()
