"""Transaction use cases.

The event is published only after the database commit. Known limit
(no outbox table, choice of simplicity): a crash between the commit and
the publication loses the event; the database stays the reference.
"""

import uuid
from collections.abc import Callable
from datetime import datetime, timezone

from pydantic import ValidationError
from sqlalchemy.orm import Session

from app.api.schemas import TransactionCreate
from app.domain import Transaction, TransactionStatus, is_allowed_transition
from app.domain.transitions import INITIAL_STATUS
from app.events import EventPublisher
from app.orm import TransactionRecord
from app.services.errors import (
    BusinessRuleError,
    ConflictError,
    NotFoundError,
)


Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def new_tx_id() -> str:
    """TX- + 32 hex chars: never collides with the simulator TX-NNNNNNNNNN."""

    return f"TX-{uuid.uuid4().hex.upper()}"


def create_transaction(
        session: Session,
        publisher: EventPublisher,
        data: TransactionCreate,
        clock: Clock = utc_now,
) -> Transaction:
    try:
        tx = Transaction(
            tx_id=new_tx_id(),
            status=INITIAL_STATUS,
            event_time=clock(),
            **data.model_dump(),
        )
    except ValidationError as exc:
        raise BusinessRuleError(
            "; ".join(error["msg"] for error in exc.errors())
        ) from exc

    session.add(TransactionRecord.from_domain(tx))
    session.commit()
    publisher.publish(tx)
    return tx


def get_transaction(session: Session, tx_id: str) -> Transaction:
    record = session.get(TransactionRecord, tx_id)
    if record is None:
        raise NotFoundError(f"Transaction {tx_id} not found")
    return record.to_domain()


def change_status(
        session: Session,
        publisher: EventPublisher,
        tx_id: str,
        target: TransactionStatus,
        clock: Clock = utc_now,
) -> Transaction:
    # Row lock (PostgreSQL): two concurrent changes cannot both succeed.
    record = session.get(TransactionRecord, tx_id, with_for_update=True)
    if record is None:
        raise NotFoundError(f"Transaction {tx_id} not found")

    if not is_allowed_transition(record.status, target):
        session.rollback()
        raise ConflictError(
            f"Transition {record.status} -> {target} is not allowed"
        )

    record.status = target
    record.event_time = clock()
    tx = record.to_domain()

    session.commit()
    publisher.publish(tx)
    return tx
