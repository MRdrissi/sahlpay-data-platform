"""PostgreSQL tables (SQLAlchemy 2)."""

from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import DateTime, Float, Numeric, String
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base
from app.domain import Merchant, Transaction


class TransactionRecord(Base):
    """Current state of a transaction; each change is also published."""

    __tablename__ = "transactions"

    tx_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    type: Mapped[str] = mapped_column(String(3))
    payer_wallet: Mapped[str] = mapped_column(String(64))
    payee_id: Mapped[str] = mapped_column(String(64))
    device_id: Mapped[str] = mapped_column(String(64))
    city: Mapped[str] = mapped_column(String(32))
    channel: Mapped[str] = mapped_column(String(8))
    status: Mapped[str] = mapped_column(String(16))
    amount_mad: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    @classmethod
    def from_domain(cls, tx: Transaction) -> "TransactionRecord":
        return cls(**tx.model_dump())

    def to_domain(self) -> Transaction:
        event_time = self.event_time
        if event_time.tzinfo is None:  # SQLite drops the time zone
            event_time = event_time.replace(tzinfo=timezone.utc)

        return Transaction(
            tx_id=self.tx_id,
            type=self.type,
            payer_wallet=self.payer_wallet,
            payee_id=self.payee_id,
            device_id=self.device_id,
            city=self.city,
            channel=self.channel,
            status=self.status,
            amount_mad=self.amount_mad,
            event_time=event_time,
        )


class MerchantRecord(Base):
    """Merchant reference (MERCHANT_SCHEMA)."""

    __tablename__ = "merchants"

    merchant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    city: Mapped[str] = mapped_column(String(32))
    category: Mapped[str] = mapped_column(String(32))
    latitude: Mapped[float] = mapped_column(Float)
    longitude: Mapped[float] = mapped_column(Float)

    @classmethod
    def from_domain(cls, merchant: Merchant) -> "MerchantRecord":
        return cls(**merchant.model_dump())

    def to_domain(self) -> Merchant:
        return Merchant(
            merchant_id=self.merchant_id,
            name=self.name,
            city=self.city,
            category=self.category,
            latitude=self.latitude,
            longitude=self.longitude,
        )
