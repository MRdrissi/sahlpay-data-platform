"""Kafka event contract: JSON Schema, examples and Spark alignment.

The Spark parsing of the examples is tested in the Jupyter container
(spark/streaming/tests/test_transaction_event_contract.py).
"""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from app.domain import Transaction, is_allowed_transition
from app.domain.transitions import INITIAL_STATUS
from tests.test_domain_alignment import SCHEMAS, _schema_field_names


CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
SCHEMA = json.loads(
    (CONTRACTS / "transaction-event.schema.json").read_text(encoding="utf-8")
)
EXAMPLES = json.loads(
    (CONTRACTS / "examples" / "transaction-events.json")
    .read_text(encoding="utf-8")
)
VALIDATOR = Draft202012Validator(SCHEMA)


def test_schema_is_valid_json_schema():
    Draft202012Validator.check_schema(SCHEMA)


def test_schema_fields_follow_transaction_schema():
    """Ten fields, same names and order as TRANSACTION_SCHEMA."""

    expected = _schema_field_names(SCHEMAS["TRANSACTION_SCHEMA"])

    assert tuple(SCHEMA["properties"]) == expected
    assert tuple(SCHEMA["required"]) == expected


@pytest.mark.parametrize("event", EXAMPLES, ids=lambda e: e["status"])
def test_examples_follow_schema_and_domain(event):
    VALIDATOR.validate(event)
    Transaction(**event)


def test_domain_serialization_follows_schema():
    """What the backend publishes (model_dump json) is schema-valid."""

    for event in EXAMPLES:
        assert Transaction(**event).model_dump(mode="json") == event


def test_examples_are_one_event_per_status_change():
    """Each tx_id starts at INITIATED and follows allowed transitions,
    so (tx_id, status) is unique, as the Silver deduplication expects."""

    keys = [(e["tx_id"], e["status"]) for e in EXAMPLES]
    assert len(keys) == len(set(keys))

    by_tx = {}
    for event in EXAMPLES:
        by_tx.setdefault(event["tx_id"], []).append(event["status"])

    for statuses in by_tx.values():
        assert statuses[0] == INITIAL_STATUS
        for current, target in zip(statuses, statuses[1:]):
            assert is_allowed_transition(current, target)


@pytest.mark.parametrize(
    "changes",
    [
        {"type": "P2M", "payee_id": "W-10003"},
        {"amount_mad": "125.50"},
        {"amount_mad": 0},
        {"event_time": "2026-12-19 10:00:00"},
        {"event_time": "2026-12-19T10:00:00+01:00"},
        {"channel": "MOBILE"},
        {"extra": 1},
    ],
)
def test_schema_rejects_invalid_events(changes):
    assert not VALIDATOR.is_valid({**EXAMPLES[0], **changes})
