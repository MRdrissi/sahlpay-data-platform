"""Merchant use cases: CRUD, idempotent loading and merchants.json export."""

import json
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.api.schemas import MerchantPage, MerchantUpdate
from app.domain import Merchant
from app.orm import MerchantRecord
from app.services.errors import ConflictError, NotFoundError


def list_merchants(session: Session, limit: int, offset: int) -> MerchantPage:
    total = session.scalar(select(func.count()).select_from(MerchantRecord))
    records = session.scalars(
        select(MerchantRecord)
        .order_by(MerchantRecord.merchant_id)
        .limit(limit)
        .offset(offset)
    )
    return MerchantPage(
        items=[r.to_domain() for r in records],
        total=total,
        limit=limit,
        offset=offset,
    )


def get_merchant(session: Session, merchant_id: str) -> Merchant:
    record = session.get(MerchantRecord, merchant_id)
    if record is None:
        raise NotFoundError(f"Merchant {merchant_id} not found")
    return record.to_domain()


def create_merchant(session: Session, merchant: Merchant) -> Merchant:
    if session.get(MerchantRecord, merchant.merchant_id) is not None:
        raise ConflictError(f"Merchant {merchant.merchant_id} already exists")

    session.add(MerchantRecord.from_domain(merchant))
    session.commit()
    return merchant


def update_merchant(
        session: Session, merchant_id: str, data: MerchantUpdate,
) -> Merchant:
    record = session.get(MerchantRecord, merchant_id)
    if record is None:
        raise NotFoundError(f"Merchant {merchant_id} not found")

    for field, value in data.model_dump().items():
        setattr(record, field, value)
    session.commit()
    return record.to_domain()


def load_merchants_file(session: Session, path: Path) -> int:
    """Upsert every merchant of a merchants.json file; return the total.

    Idempotent: loading the same file twice keeps one row per merchant_id.
    """

    merchants = [
        Merchant(**item)
        for item in json.loads(Path(path).read_text(encoding="utf-8"))
    ]
    for merchant in merchants:
        session.merge(MerchantRecord.from_domain(merchant))
    session.commit()

    return session.scalar(select(func.count()).select_from(MerchantRecord))


def export_merchants(session: Session) -> list[Merchant]:
    """Whole reference, ordered by merchant_id."""

    records = session.scalars(
        select(MerchantRecord).order_by(MerchantRecord.merchant_id)
    )
    return [r.to_domain() for r in records]


def to_merchants_json(merchants: list[Merchant]) -> str:
    """Multiline JSON array, same layout as the producer's merchants.json."""

    return json.dumps(
        [m.model_dump(mode="json") for m in merchants],
        indent=2,
        ensure_ascii=False,
    ) + "\n"
