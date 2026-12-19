"""Simulated graph_analysis, computed from Silver, until EPIC-06 publishes
the real table (ST-28-01).

The three rules and their default thresholds are those of
graph/graphframes/us27_rules.py (DEFAULT_RULES, branch epic/06):
* shared_device  : a device used by >= 3 distinct wallets;
* collector      : a wallet receiving transfers from >= 3 distinct payers,
                   average amount <= 50 MAD;
* transfer_cycle : a directed triangle of wallets, >= 1 transfer per edge.

Every row has rule_version = SIMULATED_RULE_VERSION, shown in the UI as
"données simulées". Publishing refuses to overwrite a table produced by
another rule version (the real EPIC-06 output).

    python -m fixtures.simulated_graph        (from services/dashboard)
"""

import os
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

from contracts import (
    COLLECTOR,
    GRAPH_ANALYSIS,
    GRAPH_ANALYSIS_SCHEMA,
    SHARED_DEVICE,
    SIMULATED_RULE_VERSION,
    TRANSFER_CYCLE,
)


MIN_WALLETS_PER_DEVICE = 3
MIN_DISTINCT_PAYERS = 3
MAX_AVG_AMOUNT_MAD = Decimal("50")
MIN_CYCLE_TRANSFERS = 1

TRANSACTION_COLUMNS = [
    "tx_id", "type", "payer_wallet", "payee_id", "device_id", "amount_mad",
]
SILVER_PATH = "lake/silver/transactions_clean"


def distinct_transactions(events: pd.DataFrame) -> pd.DataFrame:
    """One row per transaction: Silver holds one row per (tx_id, status).
    The producer reuses tx_ids from one run to the next, so the
    transaction is identified by all its fixed fields."""

    return events[TRANSACTION_COLUMNS].drop_duplicates().reset_index(drop=True)


def _edge(src, dst, relation, count, total):
    return {
        "src": src, "dst": dst, "relation": relation,
        "tx_count": int(count),
        "total_mad": Decimal(str(total)).quantize(Decimal("0.01")),
    }


def _shared_devices(tx: pd.DataFrame) -> list[dict]:
    uses = (
        tx.groupby(["device_id", "payer_wallet"])["amount_mad"]
        .agg(["count", "sum"]).reset_index()
    )
    rows = []
    for device, group in uses.groupby("device_id"):
        if len(group) < MIN_WALLETS_PER_DEVICE:
            continue
        group = group.sort_values("payer_wallet")
        rows.append({
            "anomaly_type": SHARED_DEVICE,
            "entity_id": device,
            "members": list(group["payer_wallet"]),
            "edges": [_edge(w, device, "USES_DEVICE", c, s)
                      for w, c, s in group[["payer_wallet", "count", "sum"]].itertuples(index=False)],
            "score": float(len(group)),
        })
    return rows


def _transfers(tx: pd.DataFrame) -> pd.DataFrame:
    p2p = tx[tx["type"] == "P2P"]
    return (
        p2p.groupby(["payer_wallet", "payee_id"])["amount_mad"]
        .agg(["count", "sum"]).reset_index()
    )


def _collectors(transfers: pd.DataFrame) -> list[dict]:
    rows = []
    for payee, group in transfers.groupby("payee_id"):
        total = sum(Decimal(str(v)) for v in group["sum"])
        if len(group) < MIN_DISTINCT_PAYERS or total / int(group["count"].sum()) > MAX_AVG_AMOUNT_MAD:
            continue
        group = group.sort_values("payer_wallet")
        rows.append({
            "anomaly_type": COLLECTOR,
            "entity_id": payee,
            "members": list(group["payer_wallet"]),
            "edges": [_edge(p, payee, "TRANSFERS_TO", c, s)
                      for p, c, s in group[["payer_wallet", "count", "sum"]].itertuples(index=False)],
            "score": float(len(group)),
        })
    return rows


def _cycles(transfers: pd.DataFrame) -> list[dict]:
    edges = {
        (a, b): (c, s)
        for a, b, c, s in transfers[["payer_wallet", "payee_id", "count", "sum"]].itertuples(index=False)
        if a != b and c >= MIN_CYCLE_TRANSFERS
    }
    targets = {}
    for a, b in edges:
        targets.setdefault(a, set()).add(b)

    rows = []
    for a, b in edges:
        for c in targets.get(b, ()):
            # Each triangle once: start from its smallest wallet.
            if c in (a, b) or (c, a) not in edges or not a < b or not a < c:
                continue
            ring = [(a, b), (b, c), (c, a)]
            rows.append({
                "anomaly_type": TRANSFER_CYCLE,
                "entity_id": a,
                "members": [a, b, c],
                "edges": [_edge(x, y, "TRANSFERS_TO", *edges[(x, y)]) for x, y in ring],
                "score": float(min(edges[edge][0] for edge in ring)),
            })
    return rows


def build_anomalies(events: pd.DataFrame, detected_at: datetime | None = None) -> pa.Table:
    tx = distinct_transactions(events)
    transfers = _transfers(tx)
    rows = _shared_devices(tx) + _collectors(transfers) + _cycles(transfers)
    detected_at = detected_at or datetime.now(timezone.utc).replace(microsecond=0)
    for row in rows:
        row.update(rule_version=SIMULATED_RULE_VERSION, detected_at=detected_at)
    return pa.Table.from_pylist(rows, schema=GRAPH_ANALYSIS_SCHEMA)


def write_anomalies(table: pa.Table, path: str, filesystem=None) -> None:
    """Replace the table, unless it holds rows of another rule version."""

    try:
        existing = ds.dataset(path, format="parquet", partitioning="hive", filesystem=filesystem)
        versions = set(existing.to_table(columns=["rule_version"]).column(0).to_pylist())
    except (FileNotFoundError, OSError):
        versions = set()
    if versions - {SIMULATED_RULE_VERSION}:
        raise RuntimeError(
            f"{path} holds {sorted(versions)}: real graph_analysis, not overwritten"
        )
    if filesystem is not None and filesystem.exists(path):
        filesystem.rm(path, recursive=True)
    ds.write_dataset(
        table, path, format="parquet", partitioning=["anomaly_type"],
        partitioning_flavor="hive", filesystem=filesystem,
        existing_data_behavior="delete_matching",
    )


def main() -> None:
    import s3fs

    fs = s3fs.S3FileSystem(
        key=os.environ["MINIO_ROOT_USER"],
        secret=os.environ["MINIO_ROOT_PASSWORD"],
        client_kwargs={"endpoint_url": os.environ.get("S3_ENDPOINT_URL", "http://localhost:9000")},
    )
    events = (
        ds.dataset(SILVER_PATH, format="parquet", partitioning="hive", filesystem=fs)
        .to_table(columns=TRANSACTION_COLUMNS).to_pandas()
    )
    table = build_anomalies(events)
    target = f"lake/{GRAPH_ANALYSIS.path}"
    write_anomalies(table, target, fs)

    counts = pd.Series(table.column("anomaly_type").to_pylist()).value_counts()
    print(f"Silver: {len(events)} rows, {len(distinct_transactions(events))} transactions")
    print(f"Written s3://{target}/ ({SIMULATED_RULE_VERSION}):")
    for anomaly_type, count in counts.items():
        print(f"  {anomaly_type:15s} {count}")


if __name__ == "__main__":
    main()
