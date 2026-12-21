"""Data contract of the dashboard (ST-33-01).

pyarrow schemas of the lake tables read by the dashboard:

* Gold KPI (EPIC-05, Delta): spark/streaming/us20_kpi_contract.py
  KPI_CITY_TUMBLING_SCHEMA, KPI_CITY_SLIDING_SCHEMA, WALLET_SESSION_SCHEMA;
  KPI_CITY_CATEGORY_SCHEMA of spark/streaming/category_kpi.py;
  paths of spark/streaming/us21_gold_delta.py.
* graph_analysis (EPIC-06, Parquet partitioned by anomaly_type): fields of
  ST-28-01 (anomaly_type, entity_id, members, edges, score, rule_version,
  detected_at); edges reuse the EDGE_SCHEMA fields of US-23.

Conformity is checked on names and types only: nullability may change
when Spark writes Delta or partitioned Parquet.
"""

from dataclasses import dataclass

import pyarrow as pa


TIMESTAMP = pa.timestamp("us", tz="UTC")

KPI_METRIC_FIELDS = [
    pa.field("event_count", pa.int64()),
    pa.field("total_mad", pa.decimal128(28, 2)),
    pa.field("average_mad", pa.decimal128(18, 2)),
    pa.field("completed_count", pa.int64()),
    pa.field("rejected_count", pa.int64()),
    pa.field("rejection_rate", pa.decimal128(5, 2)),
]

KPI_CITY_SCHEMA = pa.schema([
    pa.field("window_start", TIMESTAMP),
    pa.field("window_end", TIMESTAMP),
    pa.field("city", pa.string()),
    *KPI_METRIC_FIELDS,
])

KPI_CITY_CATEGORY_SCHEMA = pa.schema([
    pa.field("window_start", TIMESTAMP),
    pa.field("window_end", TIMESTAMP),
    pa.field("city", pa.string()),
    pa.field("merchant_category", pa.string()),
    *KPI_METRIC_FIELDS,
])

WALLET_SESSION_SCHEMA = pa.schema([
    pa.field("session_start", TIMESTAMP),
    pa.field("session_end", TIMESTAMP),
    pa.field("payer_wallet", pa.string()),
    pa.field("session_duration_seconds", pa.int64()),
    *KPI_METRIC_FIELDS,
])

GRAPH_EDGE_TYPE = pa.struct([
    pa.field("src", pa.string()),
    pa.field("dst", pa.string()),
    pa.field("relation", pa.string()),
    pa.field("tx_count", pa.int64()),
    pa.field("total_mad", pa.decimal128(28, 2)),
])

GRAPH_ANALYSIS_SCHEMA = pa.schema([
    pa.field("anomaly_type", pa.string()),
    pa.field("entity_id", pa.string()),
    pa.field("members", pa.list_(pa.string())),
    pa.field("edges", pa.list_(GRAPH_EDGE_TYPE)),
    pa.field("score", pa.float64()),
    pa.field("rule_version", pa.string()),
    pa.field("detected_at", TIMESTAMP),
])


# Allowed cities of the Silver rules (ALLOWED_CITIES, us12_cleaning.py).
CITIES = (
    "Casablanca", "Rabat", "Marrakech", "Tanger", "Fes",
    "Meknes", "Agadir", "Oujda", "Kenitra", "Tetouan",
)

# Merchant categories of the producer reference (producer/config.py).
MERCHANT_CATEGORIES = (
    "epicerie", "carburant", "telecom", "restauration", "pharmacie", "e-commerce",
)

# Values of the backend REST contract (services/contracts/openapi.json),
# used by the Simulator form.
TRANSACTION_TYPES = ("P2M", "P2P")
CHANNELS = ("APP", "USSD", "QR")
TRANSACTION_STATUSES = ("INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED")
# Allowed status changes, as in services/backend/app/domain/transitions.py
# (the backend still checks them).
ALLOWED_TRANSITIONS = {
    "INITIATED": ("AUTHORIZED", "REJECTED"),
    "AUTHORIZED": ("COMPLETED", "REJECTED"),
    "COMPLETED": ("REVERSED",),
    "REJECTED": (),
    "REVERSED": (),
}

# Anomaly types of graph/graphframes/us27_rules.py (EPIC-06).
SHARED_DEVICE = "shared_device"
TRANSFER_CYCLE = "transfer_cycle"
COLLECTOR = "collector"
ANOMALY_TYPES = (SHARED_DEVICE, TRANSFER_CYCLE, COLLECTOR)

# rule_version written by EPIC-06 (graph/graphframes/graph_analysis_contract.py).
RULE_VERSION = "us27-v1"


@dataclass(frozen=True)
class TableSpec:
    name: str
    path: str          # relative to the lake root (bucket "lake")
    format: str        # "delta" or "parquet"
    schema: pa.Schema
    time_column: str   # most recent rows first


KPI_CITY_10MIN = TableSpec(
    "kpi_city_10min", "gold/kpi_city_10min", "delta",
    KPI_CITY_SCHEMA, "window_start",
)
KPI_CITY_SLIDING = TableSpec(
    "kpi_city_sliding", "gold/kpi_city_sliding", "delta",
    KPI_CITY_SCHEMA, "window_start",
)
# Inactivity gap closing a wallet session (SESSION_GAP, us20_kpi_contract.py):
# session_end = last event + gap, so the activity lasts duration - gap.
SESSION_GAP_SECONDS = 300

WALLET_SESSIONS = TableSpec(
    "wallet_sessions", "gold/wallet_sessions", "delta",
    WALLET_SESSION_SCHEMA, "session_start",
)
KPI_CITY_CATEGORY = TableSpec(
    "kpi_city_category_10min", "gold/kpi_city_category_10min", "delta",
    KPI_CITY_CATEGORY_SCHEMA, "window_start",
)
KPI_CITY_CATEGORY_SLIDING = TableSpec(
    "kpi_city_category_sliding", "gold/kpi_city_category_sliding", "delta",
    KPI_CITY_CATEGORY_SCHEMA, "window_start",
)
GRAPH_ANALYSIS = TableSpec(
    "graph_analysis", "gold/graph_analysis", "parquet",
    GRAPH_ANALYSIS_SCHEMA, "detected_at",
)

TABLES = (KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS, KPI_CITY_CATEGORY,
          KPI_CITY_CATEGORY_SLIDING, GRAPH_ANALYSIS)


def schema_mismatches(actual: pa.Schema, expected: pa.Schema) -> list[str]:
    """Missing columns or different types (names and types only)."""

    problems = []
    for field in expected:
        index = actual.get_field_index(field.name)
        if index < 0:
            problems.append(f"missing column {field.name}")
            continue
        actual_type = actual.field(index).type
        if pa.types.is_dictionary(actual_type):  # hive partition column
            actual_type = actual_type.value_type
        if not _same_type(actual_type, field.type):
            problems.append(
                f"{field.name}: {actual_type} instead of {field.type}"
            )
    return problems


def _same_type(actual: pa.DataType, expected: pa.DataType) -> bool:
    if pa.types.is_large_string(actual) and pa.types.is_string(expected):
        return True
    if pa.types.is_large_list(actual) and pa.types.is_list(expected):
        return _same_type(actual.value_type, expected.value_type)
    if pa.types.is_list(actual) and pa.types.is_list(expected):
        return _same_type(actual.value_type, expected.value_type)
    if pa.types.is_struct(actual) and pa.types.is_struct(expected):
        return all(
            actual.get_field_index(f.name) >= 0
            and _same_type(actual.field(f.name).type, f.type)
            for f in expected
        )
    if pa.types.is_timestamp(actual) and pa.types.is_timestamp(expected):
        return actual.tz is not None  # unit may differ, UTC-aware required
    return actual.equals(expected)
