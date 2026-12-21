"""Cached access to the lake for the pages (st.cache_data with a TTL)."""

import os

import pandas as pd
import streamlit as st

from contracts import TABLES
from data_access import LakeConfig, LakeReader


REFRESH_SECONDS = int(os.environ.get("DASHBOARD_REFRESH_SECONDS", "30"))
SPECS = {spec.name: spec for spec in TABLES}


@st.cache_resource
def reader() -> LakeReader:
    return LakeReader(LakeConfig.from_env())


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def recent(table_name: str, hours: int) -> pd.DataFrame:
    return reader().recent(SPECS[table_name], hours)


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def session_summary(hours: int, top: int) -> tuple[dict, pd.DataFrame]:
    return reader().session_summary(SPECS["wallet_sessions"], hours, top)


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def anomalies() -> pd.DataFrame:
    return reader().anomalies()
