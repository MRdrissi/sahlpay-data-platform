"""Backend contracts must match the Spark schemas, the Silver cleaning
rules and the producer.

The Spark modules import pyspark, so they are read with ast (without
executing them). producer.config is pure Python.
"""

import ast
from pathlib import Path

import pytest

from app.domain import (
    Channel,
    City,
    MerchantCategory,
    TransactionStatus,
    TransactionType,
)
from app.domain.models import Merchant, Transaction
from producer import config as producer_config


REPO_ROOT = Path(__file__).resolve().parents[3]
CLEANING_RULES = REPO_ROOT / "spark" / "batch" / "us12_cleaning.py"
SPARK_SCHEMAS = REPO_ROOT / "spark" / "batch" / "dataframe_loader.py"


def _top_level_assignments(path: Path) -> dict[str, ast.expr]:
    tree = ast.parse(path.read_text(encoding="utf-8"))

    return {
        node.targets[0].id: node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id.isupper()
    }


def _schema_field_names(node: ast.expr) -> tuple[str, ...]:
    """Names of the StructField(...) calls of a StructType([...])."""

    return tuple(
        call.args[0].value
        for call in ast.walk(node)
        if isinstance(call, ast.Call)
        and getattr(call.func, "id", None) == "StructField"
    )


SILVER = {
    name: ast.literal_eval(value)
    for name, value in _top_level_assignments(CLEANING_RULES).items()
}
SCHEMAS = _top_level_assignments(SPARK_SCHEMAS)


@pytest.mark.parametrize(
    "enum, constant",
    [
        (TransactionType, "ALLOWED_TYPES"),
        (Channel, "ALLOWED_CHANNELS"),
        (TransactionStatus, "ALLOWED_STATUSES"),
        (City, "ALLOWED_CITIES"),
    ],
)
def test_values_match_silver_rules(enum, constant):
    assert {e.value for e in enum} == set(SILVER[constant])


def test_values_match_producer():
    assert {c.value for c in City} == set(producer_config.CITIES)
    assert {c.value for c in Channel} == set(producer_config.CHANNELS)
    assert {s.value for s in TransactionStatus} == set(
        producer_config.STATUSES
    )
    assert {c.value for c in MerchantCategory} == set(
        producer_config.CATEGORIES
    )


def test_model_fields_follow_spark_schemas():
    """Same names and order as TRANSACTION_SCHEMA / MERCHANT_SCHEMA."""

    assert tuple(Transaction.model_fields) == _schema_field_names(
        SCHEMAS["TRANSACTION_SCHEMA"]
    )
    assert tuple(Merchant.model_fields) == _schema_field_names(
        SCHEMAS["MERCHANT_SCHEMA"]
    )


def test_deduplication_key_fields_exist():
    assert set(SILVER["DEDUPLICATION_KEY"]) <= set(Transaction.model_fields)
