"""Deterministic local fixtures of the lake (ST-33-01).

Writes, with the same formats as production:
    <root>/gold/kpi_city_10min/     Delta (deltalake)
    <root>/gold/kpi_city_sliding/   Delta
    <root>/gold/wallet_sessions/    Delta
    <root>/gold/graph_analysis/     Parquet, anomaly_type=... partitions

    python -m fixtures.generate            (from services/dashboard)

The anomalies reproduce the scenarios injected by producer/domain/fraud.py.
Nothing is versioned: the files are regenerated on demand.
"""

import random
import shutil
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import write_deltalake

from contracts import (
    CITIES,
    COLLECTOR,
    GRAPH_ANALYSIS,
    GRAPH_ANALYSIS_SCHEMA,
    KPI_CITY_10MIN,
    KPI_CITY_CATEGORY,
    KPI_CITY_CATEGORY_SCHEMA,
    KPI_CITY_CATEGORY_SLIDING,
    KPI_CITY_SCHEMA,
    MERCHANT_CATEGORIES,
    KPI_CITY_SLIDING,
    SHARED_DEVICE,
    RULE_VERSION,
    TRANSFER_CYCLE,
    WALLET_SESSION_SCHEMA,
    WALLET_SESSIONS,
)


DEFAULT_ROOT = Path(__file__).resolve().parent / "lake"

# Last fixture window ends here; 6 hours of history.
END = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
HOURS = 6
# Relative activity of each city (Casablanca busiest).
CITY_WEIGHT = dict(zip(CITIES, (10, 7, 6, 5, 5, 3, 3, 2, 2, 2)))
CENT = Decimal("0.01")


def _metrics(rng: random.Random, events: int) -> dict:
    total = Decimal(str(round(events * rng.uniform(900, 2600), 2)))
    rejected = round(events * rng.uniform(0.08, 0.24))
    completed = round((events - rejected) * rng.uniform(0.6, 0.8))
    return {
        "event_count": events,
        "total_mad": total.quantize(CENT),
        "average_mad": (total / events).quantize(CENT),
        "completed_count": completed,
        "rejected_count": rejected,
        "rejection_rate": (Decimal(rejected * 100) / events).quantize(CENT),
    }


def city_windows(size: timedelta, step: timedelta, seed: int) -> pa.Table:
    rng = random.Random(seed)
    rows = []
    start = END - timedelta(hours=HOURS)
    while start + size <= END:
        # Daily-like ramp: more activity towards noon.
        ramp = 0.6 + 0.4 * (start - (END - timedelta(hours=HOURS))) / timedelta(hours=HOURS)
        for city in CITIES:
            events = max(1, round(CITY_WEIGHT[city] * 6 * ramp * size / timedelta(minutes=10)
                                  * rng.uniform(0.75, 1.25)))
            rows.append({
                "window_start": start,
                "window_end": start + size,
                "city": city,
                **_metrics(rng, events),
            })
        start += step
    return pa.Table.from_pylist(rows, schema=KPI_CITY_SCHEMA)


def city_category_windows(step: timedelta, seed: int) -> pa.Table:
    rng = random.Random(seed)
    rows = []
    start = END - timedelta(hours=HOURS)
    while start + timedelta(minutes=10) <= END:
        for city in CITIES:
            for category in MERCHANT_CATEGORIES:
                events = max(1, round(CITY_WEIGHT[city] * rng.uniform(0.3, 1.4)))
                rows.append({
                    "window_start": start,
                    "window_end": start + timedelta(minutes=10),
                    "city": city,
                    "merchant_category": category,
                    **_metrics(rng, events),
                })
        start += step
    return pa.Table.from_pylist(rows, schema=KPI_CITY_CATEGORY_SCHEMA)


def wallet_sessions(seed: int = 3) -> pa.Table:
    rng = random.Random(seed)
    rows = []
    for index in range(60):
        start = END - timedelta(minutes=rng.randrange(5, HOURS * 60))
        duration = rng.randrange(0, 1500)
        events = rng.randrange(1, 9)
        # Wallets of the injected scenarios: long and busy sessions.
        wallet = f"W-{88200 + index}" if index < 5 else f"W-{rng.randrange(10000, 20000)}"
        if index < 5:
            events, duration = rng.randrange(15, 30), rng.randrange(1800, 3600)
        rows.append({
            "session_start": start,
            "session_end": start + timedelta(seconds=duration + 300),
            "payer_wallet": wallet,
            "session_duration_seconds": duration,
            **_metrics(rng, events),
        })
    return pa.Table.from_pylist(rows, schema=WALLET_SESSION_SCHEMA)


def _edge(src, dst, relation, count, total):
    return {
        "src": src, "dst": dst, "relation": relation,
        "tx_count": count, "total_mad": Decimal(total).quantize(CENT),
    }


def anomalies() -> pa.Table:
    detected = END
    shared_wallets = [f"W-{88001 + i}" for i in range(16)]
    cycle = ["W-88101", "W-88102", "W-88103"]
    natural_cycle = ["W-13087", "W-18138", "W-16501"]
    payers = [f"W-{88200 + i}" for i in range(40)]
    rng = random.Random(7)

    rows = [
        {
            "anomaly_type": SHARED_DEVICE,
            "entity_id": "D-FRAUD-SHARED-000",
            "members": shared_wallets,
            "edges": [_edge(w, "D-FRAUD-SHARED-000", "USES_DEVICE", 1, "0")
                      for w in shared_wallets],
            "score": 16.0,
        },
        {
            "anomaly_type": TRANSFER_CYCLE,
            "entity_id": "W-88101",
            "members": cycle,
            "edges": [_edge(a, b, "TRANSFERS_TO", 80, "9600")
                      for a, b in zip(cycle, cycle[1:] + cycle[:1])],
            "score": 80.0,
        },
        {
            "anomaly_type": TRANSFER_CYCLE,
            "entity_id": "W-13087",
            "members": natural_cycle,
            "edges": [_edge(a, b, "TRANSFERS_TO", 1, str(rng.randrange(200, 3000)))
                      for a, b in zip(natural_cycle, natural_cycle[1:] + natural_cycle[:1])],
            "score": 1.0,
        },
        {
            "anomaly_type": COLLECTOR,
            "entity_id": "W-88999",
            "members": payers,
            "edges": [_edge(p, "W-88999", "TRANSFERS_TO", 1, f"{rng.uniform(5, 30):.2f}")
                      for p in payers],
            "score": 40.0,
        },
    ]
    for row in rows:
        row.update(rule_version=RULE_VERSION, detected_at=detected)
    return pa.Table.from_pylist(rows, schema=GRAPH_ANALYSIS_SCHEMA)


def generate(root: Path = DEFAULT_ROOT) -> Path:
    """(Re)write every fixture table under root; return root."""

    root = Path(root)
    if root.exists():
        shutil.rmtree(root)

    tables = {
        KPI_CITY_10MIN: city_windows(timedelta(minutes=10), timedelta(minutes=10), 1),
        KPI_CITY_SLIDING: city_windows(timedelta(minutes=10), timedelta(minutes=5), 2),
        WALLET_SESSIONS: wallet_sessions(),
        KPI_CITY_CATEGORY: city_category_windows(timedelta(minutes=10), 4),
        KPI_CITY_CATEGORY_SLIDING: city_category_windows(timedelta(minutes=5), 5),
    }
    for spec, table in tables.items():
        write_deltalake(str(root / spec.path), table, mode="overwrite")

    ds.write_dataset(
        anomalies(),
        root / GRAPH_ANALYSIS.path,
        format="parquet",
        partitioning=["anomaly_type"],
        partitioning_flavor="hive",
        existing_data_behavior="delete_matching",
    )
    return root


if __name__ == "__main__":
    print(f"Fixtures written to {generate()}")
