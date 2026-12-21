"""ST-33-02: bounded reads, empty and error states, configuration."""

from datetime import timedelta

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from contracts import (
    COLLECTOR,
    GRAPH_ANALYSIS,
    KPI_CITY_10MIN,
    WALLET_SESSIONS,
)
from data_access import DataNotAvailable, LakeConfig, LakeError, LakeReader


def test_recent_keeps_only_the_requested_hours(reader):
    data = reader.recent(KPI_CITY_10MIN, hours=1)
    latest = data["window_start"].max()
    assert data["window_start"].min() >= latest - timedelta(hours=1)
    assert data["window_start"].is_monotonic_decreasing


def test_reads_are_bounded_by_max_rows(lake_root):
    reader = LakeReader(LakeConfig(root=str(lake_root), max_rows=7))
    assert len(reader.recent(KPI_CITY_10MIN, hours=24)) == 7
    assert len(reader.anomalies()) <= 7


def test_session_summary_counts_every_session_not_only_max_rows(lake_root):
    capped = LakeReader(LakeConfig(root=str(lake_root), max_rows=7))
    full = LakeReader(LakeConfig(root=str(lake_root)))
    summary, top = capped.session_summary(WALLET_SESSIONS, hours=24, top=3)
    everything = full.recent(WALLET_SESSIONS, hours=24)
    assert summary["sessions"] == len(everything) > 7
    assert summary["events"] == everything["event_count"].sum()
    assert summary["multi"] == (everything["event_count"] > 1).sum()
    # The busiest sessions of the whole history, most events first.
    assert len(top) == 3
    assert list(top["event_count"]) == sorted(everything["event_count"], reverse=True)[:3]


def test_decimals_become_floats(reader):
    data = reader.recent(WALLET_SESSIONS)
    assert data["total_mad"].dtype == float
    assert data["rejection_rate"].between(0, 100).all()


def test_anomalies_sorted_by_score_and_filterable(reader):
    data = reader.anomalies()
    assert list(data["score"]) == sorted(data["score"], reverse=True)
    collectors = reader.anomalies(COLLECTOR)
    assert set(collectors["anomaly_type"]) == {COLLECTOR}
    assert collectors.iloc[0]["entity_id"] == "W-88999"


def test_missing_table_is_an_empty_state(tmp_path):
    reader = LakeReader(LakeConfig(root=str(tmp_path)))
    with pytest.raises(DataNotAvailable):
        reader.recent(KPI_CITY_10MIN)
    with pytest.raises(DataNotAvailable):
        reader.anomalies()


def test_empty_table_is_an_empty_state(tmp_path):
    write_deltalake(
        str(tmp_path / KPI_CITY_10MIN.path),
        KPI_CITY_10MIN.schema.empty_table(),
    )
    with pytest.raises(DataNotAvailable):
        LakeReader(LakeConfig(root=str(tmp_path))).recent(KPI_CITY_10MIN)


def test_table_breaking_the_contract_is_an_error(tmp_path):
    write_deltalake(
        str(tmp_path / KPI_CITY_10MIN.path),
        pa.table({"city": ["Rabat"], "event_count": [1]}),
    )
    with pytest.raises(LakeError, match="breaks the contract"):
        LakeReader(LakeConfig(root=str(tmp_path))).recent(KPI_CITY_10MIN)


def test_unreachable_minio_is_an_error():
    config = LakeConfig(
        source="minio", root="s3://lake", s3_endpoint_url="http://127.0.0.1:9",
        access_key="x", secret_key="y",
    )
    with pytest.raises(LakeError):
        LakeReader(config).anomalies()


def test_config_from_env():
    config = LakeConfig.from_env({
        "DASHBOARD_DATA_SOURCE": "minio",
        "MINIO_ROOT_USER": "user",
        "MINIO_ROOT_PASSWORD": "secret",
        "S3_ENDPOINT_URL": "http://minio:9000",
        "DASHBOARD_MAX_ROWS": "100",
    })
    assert (config.root, config.is_s3, config.max_rows) == ("s3://lake", True, 100)
    assert config.access_key == "user"

    assert LakeConfig.from_env({}).source == "fixtures"
    with pytest.raises(ValueError):
        LakeConfig.from_env({"DASHBOARD_DATA_SOURCE": "csv"})


def test_graph_analysis_path(reader, lake_root):
    assert reader.uri(GRAPH_ANALYSIS) == f"{lake_root}/gold/graph_analysis"
