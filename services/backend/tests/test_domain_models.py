"""Transaction and Merchant model tests."""

from datetime import datetime, timezone
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.domain import Merchant, Transaction


VALID_P2M = {
    "tx_id": "TX-0000000001",
    "type": "P2M",
    "payer_wallet": "W-10001",
    "payee_id": "M-001",
    "device_id": "D-10001",
    "city": "Rabat",
    "channel": "APP",
    "status": "INITIATED",
    "amount_mad": "125.50",
    "event_time": "2026-12-19T10:00:00Z",
}

VALID_MERCHANT = {
    "merchant_id": "M-001",
    "name": "Merchant 001",
    "city": "Rabat",
    "category": "epicerie",
    "latitude": 34.02,
    "longitude": -6.84,
}


def tx(**changes):
    return {**VALID_P2M, **changes}


def test_valid_p2m_transaction():
    t = Transaction(**VALID_P2M)

    assert t.amount_mad == Decimal("125.50")
    assert t.event_time == datetime(2026, 12, 19, 10, tzinfo=timezone.utc)


def test_valid_p2p_transaction():
    assert Transaction(**tx(type="P2P", payee_id="W-10002")).type == "P2P"


def test_producer_fraud_device_is_accepted():
    """The producer emits D-FRAUD-SHARED-000: only the prefix is checked."""

    assert Transaction(**tx(device_id="D-FRAUD-SHARED-000"))


def test_event_time_is_converted_to_utc():
    t = Transaction(**tx(event_time="2026-12-19T11:00:00+01:00"))

    assert t.event_time == datetime(2026, 12, 19, 10, tzinfo=timezone.utc)


def test_json_serialization_matches_producer_format():
    """amount_mad as a JSON number, event_time as YYYY-MM-DDTHH:MM:SSZ."""

    data = Transaction(
        **tx(event_time="2026-12-19T11:00:00.750+01:00")
    ).model_dump(mode="json")

    assert data["amount_mad"] == 125.5
    assert isinstance(data["amount_mad"], float)
    assert data["event_time"] == "2026-12-19T10:00:00Z"


@pytest.mark.parametrize(
    "changes",
    [
        # P2M/P2P payee rules (filter_business_values).
        {"type": "P2M", "payee_id": "W-10002"},
        {"type": "P2P", "payee_id": "M-001"},
        {"type": "P2M", "payee_id": "M-"},
        # Allowed values.
        {"type": "B2B"},
        {"channel": "MOBILE"},
        {"status": "CANCELLED"},
        {"city": "Paris"},
        # Strictly positive amount, two decimals at most.
        {"amount_mad": "0"},
        {"amount_mad": "-5"},
        {"amount_mad": "1.234"},
        # Prefixes and required text.
        {"payer_wallet": "X-10001"},
        {"device_id": "10001"},
        {"tx_id": "   "},
        # Time zone required.
        {"event_time": "2026-12-19T10:00:00"},
        # No unknown field.
        {"extra": "x"},
    ],
)
def test_invalid_transaction_is_rejected(changes):
    with pytest.raises(ValidationError):
        Transaction(**tx(**changes))


@pytest.mark.parametrize(
    "field",
    list(VALID_P2M),
)
def test_every_transaction_field_is_required(field):
    data = dict(VALID_P2M)
    del data[field]

    with pytest.raises(ValidationError):
        Transaction(**data)


def test_valid_merchant():
    assert Merchant(**VALID_MERCHANT).category == "epicerie"


@pytest.mark.parametrize(
    "changes",
    [
        {"merchant_id": "W-001"},
        {"name": ""},
        {"city": "Paris"},
        {"category": "banque"},
        {"latitude": 91},
        {"longitude": -181},
    ],
)
def test_invalid_merchant_is_rejected(changes):
    with pytest.raises(ValidationError):
        Merchant(**{**VALID_MERCHANT, **changes})
