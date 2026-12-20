"""Request and response schemas of the REST API.

Transaction and Merchant (app.domain) are used directly as responses.
"""

from pydantic import BaseModel, ConfigDict, Field

from app.domain.models import (
    AmountMad,
    DeviceId,
    Merchant,
    Text,
    WalletId,
)
from app.domain.values import (
    Channel,
    City,
    MerchantCategory,
    TransactionStatus,
    TransactionType,
)


class ErrorResponse(BaseModel):
    """Body of 400, 404 and 409 errors (FastAPI HTTPException)."""

    detail: str

    model_config = ConfigDict(
        json_schema_extra={"examples": [{"detail": "Transaction not found"}]}
    )


class TransactionCreate(BaseModel):
    """New payment. The server sets tx_id, status (INITIATED) and
    event_time. The P2M/P2P payee rule is checked by the service (400)."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [{
                "type": "P2M",
                "payer_wallet": "W-10001",
                "payee_id": "M-001",
                "device_id": "D-10001",
                "city": "Rabat",
                "channel": "APP",
                "amount_mad": 125.5,
            }],
        },
    )

    type: TransactionType
    payer_wallet: WalletId
    payee_id: Text
    device_id: DeviceId
    city: City
    channel: Channel
    amount_mad: AmountMad


class StatusChange(BaseModel):
    """Target status; refused with 409 if the state machine forbids it."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [{"status": "AUTHORIZED"}]},
    )

    status: TransactionStatus


class MerchantUpdate(BaseModel):
    """Full replacement of a merchant; merchant_id comes from the path."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [{
                "name": "Merchant 001",
                "city": "Rabat",
                "category": "pharmacie",
                "latitude": 34.0209,
                "longitude": -6.8416,
            }],
        },
    )

    name: Text
    city: City
    category: MerchantCategory
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class MerchantPage(BaseModel):
    """One page of merchants, ordered by merchant_id."""

    items: list[Merchant]
    total: int
    limit: int
    offset: int


def error_responses(*codes: int) -> dict:
    """OpenAPI declaration of the error codes of a route."""

    descriptions = {
        400: "Business rule violated",
        404: "Resource not found",
        409: "Conflict with the current state",
    }
    return {
        code: {"model": ErrorResponse, "description": descriptions[code]}
        for code in codes
    }
