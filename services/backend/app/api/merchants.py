"""Merchants routes."""

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.orm import Session

from app.api.deps import get_session
from app.api.schemas import MerchantPage, MerchantUpdate, error_responses
from app.domain.models import Merchant
from app.services import merchants as service


router = APIRouter(prefix="/merchants", tags=["merchants"])


@router.get("", summary="List merchants (paginated)")
def list_merchants(
        limit: int = Query(50, ge=1, le=500),
        offset: int = Query(0, ge=0),
        session: Session = Depends(get_session),
) -> MerchantPage:
    return service.list_merchants(session, limit, offset)


# Declared before /{merchant_id} so that "export" is not taken as an id.
@router.get(
    "/export",
    summary="Export the reference in the merchants.json format",
)
def export_merchants(session: Session = Depends(get_session)) -> list[Merchant]:
    return service.export_merchants(session)


@router.get(
    "/{merchant_id}",
    responses=error_responses(404),
    summary="Get a merchant",
)
def get_merchant(
        merchant_id: str,
        session: Session = Depends(get_session),
) -> Merchant:
    return service.get_merchant(session, merchant_id)


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(409),
    summary="Create a merchant",
)
def create_merchant(
        body: Merchant,
        session: Session = Depends(get_session),
) -> Merchant:
    return service.create_merchant(session, body)


@router.put(
    "/{merchant_id}",
    responses=error_responses(404),
    summary="Update a merchant",
)
def update_merchant(
        merchant_id: str,
        body: MerchantUpdate,
        session: Session = Depends(get_session),
) -> Merchant:
    return service.update_merchant(session, merchant_id, body)
