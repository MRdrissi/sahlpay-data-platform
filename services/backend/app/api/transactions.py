"""Transactions routes."""

from fastapi import APIRouter, Depends, status
from sqlalchemy.orm import Session

from app.api.deps import get_publisher, get_session
from app.api.schemas import StatusChange, TransactionCreate, error_responses
from app.domain.models import Transaction
from app.events import EventPublisher
from app.services import transactions as service


router = APIRouter(prefix="/transactions", tags=["transactions"])


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400),
    summary="Create a transaction (status INITIATED)",
)
def create_transaction(
        body: TransactionCreate,
        session: Session = Depends(get_session),
        publisher: EventPublisher = Depends(get_publisher),
) -> Transaction:
    return service.create_transaction(session, publisher, body)


@router.get(
    "/{tx_id}",
    responses=error_responses(404),
    summary="Get the current state of a transaction",
)
def get_transaction(
        tx_id: str,
        session: Session = Depends(get_session),
) -> Transaction:
    return service.get_transaction(session, tx_id)


@router.post(
    "/{tx_id}/status",
    responses=error_responses(404, 409),
    summary="Change the status of a transaction",
)
def change_status(
        tx_id: str,
        body: StatusChange,
        session: Session = Depends(get_session),
        publisher: EventPublisher = Depends(get_publisher),
) -> Transaction:
    return service.change_status(session, publisher, tx_id, body.status)
