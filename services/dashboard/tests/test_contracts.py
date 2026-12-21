"""ST-33-01: dashboard contract aligned with the Spark contracts, and
fixtures conform to it."""

import ast

import pyarrow as pa
import pyarrow.dataset as ds
import pytest
from deltalake import DeltaTable

from contracts import (
    ANOMALY_TYPES,
    CITIES,
    GRAPH_ANALYSIS,
    KPI_CITY_10MIN,
    KPI_CITY_CATEGORY,
    KPI_CITY_CATEGORY_SLIDING,
    KPI_CITY_SLIDING,
    MERCHANT_CATEGORIES,
    TABLES,
    WALLET_SESSIONS,
    schema_mismatches,
)
from conftest import REPO_ROOT


KPI_CONTRACT = REPO_ROOT / "spark" / "streaming" / "us20_kpi_contract.py"
GOLD_DELTA = REPO_ROOT / "spark" / "streaming" / "us21_gold_delta.py"
CLEANING = REPO_ROOT / "spark" / "batch" / "us12_cleaning.py"
CATEGORY_KPI = REPO_ROOT / "spark" / "streaming" / "category_kpi.py"
PRODUCER_CONFIG = REPO_ROOT / "producer" / "config.py"


def _spark_type(node, constants) -> pa.DataType:
    if isinstance(node, ast.Name):
        return constants[node.id]
    name = node.func.id
    if name == "DecimalType":
        return pa.decimal128(*(arg.value for arg in node.args))
    return {
        "TimestampType": pa.timestamp("us", tz="UTC"),
        "StringType": pa.string(),
        "LongType": pa.int64(),
    }[name]


def spark_schemas() -> dict[str, pa.Schema]:
    """StructType schemas of us20_kpi_contract.py and category_kpi.py,
    read without pyspark."""

    constants, field_groups, schemas = {}, {}, {}
    for path in (KPI_CONTRACT, CATEGORY_KPI):
        _collect(ast.parse(path.read_text(encoding="utf-8")), constants, field_groups, schemas)
    return schemas


def _collect(tree, constants, field_groups, schemas) -> None:

    def fields(elements):
        out = []
        for element in elements:
            if isinstance(element, ast.Starred):
                out.extend(field_groups[element.value.id])
            else:
                out.append(pa.field(element.args[0].value, _spark_type(element.args[1], constants)))
        return out

    for statement in tree.body:
        if not isinstance(statement, ast.Assign):
            continue
        name, value = statement.targets[0].id, statement.value
        if isinstance(value, ast.Call) and getattr(value.func, "id", "") == "DecimalType":
            constants[name] = _spark_type(value, constants)
        elif isinstance(value, ast.Tuple):
            field_groups[name] = fields(value.elts)
        elif isinstance(value, ast.Call) and getattr(value.func, "id", "") == "StructType":
            schemas[name] = pa.schema(fields(value.args[0].elts))


@pytest.mark.parametrize("spark_name, spec", [
    ("KPI_CITY_TUMBLING_SCHEMA", KPI_CITY_10MIN),
    ("KPI_CITY_SLIDING_SCHEMA", KPI_CITY_SLIDING),
    ("WALLET_SESSION_SCHEMA", WALLET_SESSIONS),
    ("KPI_CITY_CATEGORY_SCHEMA", KPI_CITY_CATEGORY),
    ("KPI_CITY_CATEGORY_SCHEMA", KPI_CITY_CATEGORY_SLIDING),
])
def test_gold_schemas_match_spark_contract(spark_name, spec):
    expected = spark_schemas()[spark_name]
    assert spec.schema.names == expected.names
    assert schema_mismatches(expected, spec.schema) == []


def test_gold_paths_match_spark_writer():
    source = GOLD_DELTA.read_text(encoding="utf-8")
    for spec in (KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS, KPI_CITY_CATEGORY,
                 KPI_CITY_CATEGORY_SLIDING):
        assert f'"{spec.name}/"' in source
        assert spec.path == f"gold/{spec.name}"


def test_categories_match_producer():
    tree = ast.parse(PRODUCER_CONFIG.read_text(encoding="utf-8"))
    for statement in tree.body:
        if isinstance(statement, ast.Assign) and statement.targets[0].id == "CATEGORIES":
            assert ast.literal_eval(statement.value) == MERCHANT_CATEGORIES
            return
    pytest.fail("CATEGORIES not found")


def test_cities_match_silver_rules():
    tree = ast.parse(CLEANING.read_text(encoding="utf-8"))
    for statement in tree.body:
        if isinstance(statement, ast.Assign) and statement.targets[0].id == "ALLOWED_CITIES":
            assert set(ast.literal_eval(statement.value)) == set(CITIES)
            return
    pytest.fail("ALLOWED_CITIES not found")


@pytest.mark.parametrize("spec", TABLES, ids=lambda spec: spec.name)
def test_fixtures_conform_to_contract(lake_root, spec):
    path = lake_root / spec.path
    if spec.format == "delta":
        dataset = DeltaTable(str(path)).to_pyarrow_dataset()
    else:
        dataset = ds.dataset(path, format="parquet", partitioning="hive")
    assert schema_mismatches(dataset.schema, spec.schema) == []
    assert dataset.count_rows() > 0


def test_fixtures_contain_the_three_anomaly_types(lake_root):
    table = ds.dataset(
        lake_root / GRAPH_ANALYSIS.path, format="parquet", partitioning="hive"
    ).to_table()
    assert set(table.column("anomaly_type").to_pylist()) == set(ANOMALY_TYPES)


def test_mismatch_reports_missing_column_and_wrong_type():
    broken = pa.schema([
        pa.field("window_start", pa.timestamp("us", tz="UTC")),
        pa.field("city", pa.int64()),
    ])
    problems = schema_mismatches(broken, KPI_CITY_10MIN.schema)
    assert "missing column window_end" in problems
    assert any(problem.startswith("city:") for problem in problems)


def test_timezone_naive_timestamp_is_refused():
    naive = pa.schema([pa.field("detected_at", pa.timestamp("us"))])
    assert any("detected_at" in p for p in schema_mismatches(naive, GRAPH_ANALYSIS.schema))
