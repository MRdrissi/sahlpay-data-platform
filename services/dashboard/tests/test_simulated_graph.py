"""Simulated graph_analysis: the US-27 rules on Silver-like events find the
three scenarios injected by producer/domain/fraud.py, and publishing never
overwrites a real (non simulated) table."""

import random
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pytest

from contracts import (
    COLLECTOR,
    GRAPH_ANALYSIS_SCHEMA,
    SHARED_DEVICE,
    SIMULATED_RULE_VERSION,
    TRANSFER_CYCLE,
)
from fixtures.simulated_graph import build_anomalies, distinct_transactions, write_anomalies
from producer.domain.fraud import fraud_overrides


def injected_events() -> pd.DataFrame:
    """80 injected transactions + ordinary ones, one row per status."""

    rng = random.Random(1)
    merchant = {"merchant_id": "M-001", "city": "Rabat"}
    rows = []
    for index in range(80):
        event = {"amount_mad": 100.0, **fraud_overrides(index, rng, merchant)}
        rows.append({"tx_id": f"TX-{index:010d}", **event})
    for index in range(80, 200):  # ordinary: own device, distinct payees
        rows.append({
            "tx_id": f"TX-{index:010d}", "type": "P2P", "payer_wallet": f"W-{index}",
            "payee_id": f"W-{index + 1000}", "device_id": f"D-{index}", "amount_mad": 20.0,
        })
    events = pd.DataFrame(rows)
    # Silver keeps one row per (tx_id, status): duplicate every transaction.
    return pd.concat([events, events], ignore_index=True)


@pytest.fixture(scope="module")
def anomalies() -> pd.DataFrame:
    return build_anomalies(injected_events()).to_pandas()


def test_one_row_per_transaction():
    assert len(distinct_transactions(injected_events())) == 200


def test_finds_exactly_the_three_injected_scenarios(anomalies):
    assert sorted(zip(anomalies["anomaly_type"], anomalies["entity_id"])) == [
        (COLLECTOR, "W-88999"),
        (SHARED_DEVICE, "D-FRAUD-SHARED-000"),
        (TRANSFER_CYCLE, "W-88101"),
    ]


def test_members_and_scores(anomalies):
    rows = anomalies.set_index("anomaly_type")
    assert list(rows.loc[SHARED_DEVICE, "members"]) == [f"W-{n}" for n in range(88001, 88017)]
    assert rows.loc[SHARED_DEVICE, "score"] == 16
    assert list(rows.loc[COLLECTOR, "members"]) == [f"W-{n}" for n in range(88200, 88240)]
    assert list(rows.loc[TRANSFER_CYCLE, "members"]) == ["W-88101", "W-88102", "W-88103"]
    assert rows.loc[TRANSFER_CYCLE, "score"] == 8  # 24 transfers over 3 edges


def test_cycle_edges_carry_counts_and_amounts(anomalies):
    cycle = anomalies[anomalies["anomaly_type"] == TRANSFER_CYCLE].iloc[0]
    edges = {(e["src"], e["dst"]): e for e in cycle["edges"]}
    assert set(edges) == {("W-88101", "W-88102"), ("W-88102", "W-88103"), ("W-88103", "W-88101")}
    assert edges[("W-88101", "W-88102")]["total_mad"] == Decimal("960.00")


def test_collector_needs_small_average_amount():
    events = injected_events()
    events.loc[events["payee_id"] == "W-88999", "amount_mad"] = 60.0
    types = set(build_anomalies(events).column("anomaly_type").to_pylist())
    assert COLLECTOR not in types


def test_rows_are_marked_simulated(anomalies):
    assert set(anomalies["rule_version"]) == {SIMULATED_RULE_VERSION}


def test_publish_replaces_simulated_table(tmp_path):
    path = str(tmp_path / "graph_analysis")
    table = build_anomalies(injected_events())
    write_anomalies(table, path)
    write_anomalies(table, path)
    assert ds.dataset(path, format="parquet", partitioning="hive").count_rows() == 3


def test_publish_never_overwrites_real_table(tmp_path):
    path = str(tmp_path / "graph_analysis")
    real = build_anomalies(injected_events()).to_pylist()
    for row in real:
        row["rule_version"] = "us27-v1"
    ds.write_dataset(pa.Table.from_pylist(real, schema=GRAPH_ANALYSIS_SCHEMA), path, format="parquet",
                     partitioning=["anomaly_type"], partitioning_flavor="hive")
    with pytest.raises(RuntimeError, match="not overwritten"):
        write_anomalies(build_anomalies(injected_events()), path)


def test_detected_at_is_utc():
    when = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
    table = build_anomalies(injected_events(), detected_at=when)
    assert table.column("detected_at")[0].as_py() == when
