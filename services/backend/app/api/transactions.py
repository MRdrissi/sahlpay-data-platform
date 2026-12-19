"""Transactions routes."""

from fastapi import APIRouter, HTTPException, status

from app.api.schemas import StatusChange, TransactionCreate, error_responses
from app.domain.models import Transaction


router = APIRouter(prefix="/transactions", tags=["transactions"])


def _not_implemented():
    raise HTTPException(status.HTTP_501_NOT_IMPLEMENTED, "Not implemented")


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400),
    summary="Create a transaction (status INITIATED)",
)
def create_transaction(body: TransactionCreate) -> Transaction:
    _not_implemented()


@router.get(
    "/{tx_id}",
    responses=error_responses(404),
    summary="Get the current state of a transaction",
)
def get_transaction(tx_id: str) -> Transaction:
    _not_implemented()


@router.post(
    "/{tx_id}/status",
    responses=error_responses(404, 409),
    summary="Change the status of a transaction",
)
def change_status(tx_id: str, body: StatusChange) -> Transaction:
    _not_implemented()
