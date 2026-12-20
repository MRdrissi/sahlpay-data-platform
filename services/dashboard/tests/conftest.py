import os
from pathlib import Path

import pytest
import streamlit as st

from data_access import LakeConfig, LakeReader
from fixtures.generate import generate


REPO_ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture(scope="session")
def lake_root(tmp_path_factory) -> Path:
    """Fresh fixture lake, independent of fixtures/lake."""

    return generate(tmp_path_factory.mktemp("lake"))


@pytest.fixture
def reader(lake_root) -> LakeReader:
    return LakeReader(LakeConfig(root=str(lake_root)))


@pytest.fixture
def app_env(lake_root, monkeypatch):
    """Environment of an AppTest run on the fixture lake."""

    monkeypatch.setenv("DASHBOARD_DATA_SOURCE", "fixtures")
    monkeypatch.setenv("DASHBOARD_LAKE_ROOT", str(lake_root))
    monkeypatch.setenv("DASHBOARD_BACKEND_URL", "http://127.0.0.1:9")  # closed port
    os.chdir(Path(__file__).resolve().parents[1])
    # Caches outlive an AppTest run: start each test from a cold cache.
    st.cache_data.clear()
    st.cache_resource.clear()
    yield lake_root
    st.cache_data.clear()
    st.cache_resource.clear()
