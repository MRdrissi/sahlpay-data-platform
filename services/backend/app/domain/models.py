"""Pydantic models of the business entities.

Field names and types mirror TRANSACTION_SCHEMA and MERCHANT_SCHEMA
(spark/batch/dataframe_loader.py).
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    StringConstraints,
    model_validator,
)

from .values import (
    DEVICE_PREFIX,
    MERCHANT_PREFIX,
    PAYEE_PREFIX_BY_TYPE,
    WALLET_PREFIX,
    Channel,
    City,
    MerchantCategory,
    TransactionStatus,
    TransactionType,
)


# Non-blank text, surrounding spaces removed (Silver rejects blanks).
Text = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
]


def _has_prefix(value: str, prefix: str) -> bool:
    """True when value is the prefix followed by at least one character."""
    return value.startswith(prefix) and len(value) > len(prefix)


def _prefixed(prefix: str):
    def check(value: str) -> str:
        if not _has_prefix(value, prefix):
            raise ValueError(f"must start with '{prefix}'")
        return value

    return AfterValidator(check)


def _to_utc(value: datetime) -> datetime:
    """Convert to UTC, at second precision (format of the events)."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("must include an explicit time zone")
    return value.astimezone(timezone.utc).replace(microsecond=0)


WalletId = Annotated[Text, _prefixed(WALLET_PREFIX)]
MerchantId = Annotated[Text, _prefixed(MERCHANT_PREFIX)]
DeviceId = Annotated[Text, _prefixed(DEVICE_PREFIX)]
# JSON format read by Spark (TIMESTAMP_FORMAT), as emitted by the producer.
UtcDatetime = Annotated[
    datetime,
    AfterValidator(_to_utc),
    PlainSerializer(
        lambda value: value.strftime("%Y-%m-%dT%H:%M:%SZ"),
        return_type=str,
        when_used="json",
    ),
]
# Exact Decimal in Python; JSON number (not string), as the producer emits.
AmountMad = Annotated[
    Decimal,
    Field(gt=0, max_digits=18, decimal_places=2),
    PlainSerializer(float, return_type=float, when_used="json"),
]


class Transaction(BaseModel):
    """One state of a payment, as stored and published."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [{
                "tx_id": "TX-3F2A9C1E7B5D4A60B8E1C2D3F4A5B6C7",
                "type": "P2M",
                "payer_wallet": "W-10001",
                "payee_id": "M-001",
                "device_id": "D-10001",
                "city": "Rabat",
                "channel": "APP",
                "status": "INITIATED",
                "amount_mad": 125.5,
                "event_time": "2026-12-19T10:00:00Z",
            }],
        },
    )

    tx_id: Text
    type: TransactionType
    payer_wallet: WalletId
    payee_id: Text
    device_id: DeviceId
    city: City
    channel: Channel
    status: TransactionStatus
    amount_mad: AmountMad
    event_time: UtcDatetime

    @model_validator(mode="after")
    def check_payee_matches_type(self) -> "Transaction":
        """P2M pays a merchant (M-), P2P pays a wallet (W-)."""

        prefix = PAYEE_PREFIX_BY_TYPE[self.type]

        if not _has_prefix(self.payee_id, prefix):
            raise ValueError(
                f"payee_id must start with '{prefix}' "
                f"for a {self.type} transaction"
            )

        return self


class Merchant(BaseModel):
    """One entry of the merchant reference."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [{
                "merchant_id": "M-001",
                "name": "Merchant 001",
                "city": "Rabat",
                "category": "epicerie",
                "latitude": 34.0209,
                "longitude": -6.8416,
            }],
        },
    )

    merchant_id: MerchantId
    name: Text
    city: City
    category: MerchantCategory
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
