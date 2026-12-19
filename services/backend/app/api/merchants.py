"""Merchants routes."""

from fastapi import APIRouter, HTTPException, Query, status

from app.api.schemas import MerchantPage, MerchantUpdate, error_responses
from app.domain.models import Merchant


router = APIRouter(prefix="/merchants", tags=["merchants"])


def _not_implemented():
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "Not implemented")


@router.get("", summary="List merchants (paginated)")
def list_merchants(
        limit: int = Query(50, ge=1, le=500),
        offset: int = Query(0, ge=0),
) -> MerchantPage:
    _not_implemented()


# Declared before /{merchant_id} so that "export" is not taken as an id.
@router.get(
    "/export",
    summary="Export the reference in the merchants.json format",
)
def export_merchants() -> list[Merchant]:
    _not_implemented()


@router.get(
    "/{merchant_id}",
    responses=error_responses(404),
    summary="Get a merchant",
)
def get_merchant(merchant_id: str) -> Merchant:
    _not_implemented()


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(409),
    summary="Create a merchant",
)
def create_merchant(body: Merchant) -> Merchant:
    _not_implemented()


@router.put(
    "/{merchant_id}",
    responses=error_responses(404),
    summary="Update a merchant",
)
def update_merchant(merchant_id: str, body: MerchantUpdate) -> Merchant:
    _not_implemented()
