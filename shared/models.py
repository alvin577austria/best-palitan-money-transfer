"""
SQLAlchemy ORM models for the three services.
All models live in one module so any service can call Base.metadata.create_all()
and end up with the full schema locally -- in a real multi-team deployment each
service would own and migrate only its own tables.
"""
import enum
import uuid
from datetime import datetime, timezone

from sqlalchemy import BigInteger, DateTime, Enum, Index, Numeric, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from shared.db import Base


def _uuid() -> uuid.UUID:
    return uuid.uuid4()


def _now() -> datetime:
    return datetime.now(timezone.utc)


class TransferStatus(str, enum.Enum):
    PENDING = "PENDING"          # created, event published, awaiting payment result
    PROCESSING = "PROCESSING"    # picked up by payment-service
    COMPLETED = "COMPLETED"      # payment succeeded
    FAILED = "FAILED"            # payment declined / errored


class PaymentStatus(str, enum.Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"


class NotificationStatus(str, enum.Enum):
    SENT = "SENT"
    FAILED = "FAILED"


class Transfer(Base):
    """Owned by transfer-service."""

    __tablename__ = "transfers"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    sender_account: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    receiver_account: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    amount: Mapped[float] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False, default="USD")
    note: Mapped[str | None] = mapped_column(Text, nullable=True)

    status: Mapped[TransferStatus] = mapped_column(
        Enum(TransferStatus, name="transfer_status"),
        nullable=False,
        default=TransferStatus.PENDING,
        index=True,
    )
    failure_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, onupdate=_now)


class Payment(Base):
    """Owned by payment-service."""

    __tablename__ = "payments"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    # unique: one payment per transfer. Kafka + the outbox deliver at-least-once,
    # so payment-service must be able to tell "already processed" from "new".
    transfer_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), unique=True, index=True, nullable=False
    )
    amount: Mapped[float] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)

    status: Mapped[PaymentStatus] = mapped_column(
        Enum(PaymentStatus, name="payment_status"), nullable=False
    )
    provider_reference: Mapped[str] = mapped_column(String(64), nullable=False)
    failure_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)


class Notification(Base):
    """Owned by notification-service."""

    __tablename__ = "notifications"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=_uuid)
    # unique: one result notification per transfer (idempotent under redelivery).
    transfer_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), unique=True, index=True, nullable=False
    )
    channel: Mapped[str] = mapped_column(String(32), nullable=False, default="EMAIL")
    recipient: Mapped[str] = mapped_column(String(128), nullable=False)
    subject: Mapped[str] = mapped_column(String(255), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)

    status: Mapped[NotificationStatus] = mapped_column(
        Enum(NotificationStatus, name="notification_status"), nullable=False
    )

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)


class OutboxEvent(Base):
    """
    Transactional outbox. A service inserts a row here in the SAME database
    transaction as its business change; an OutboxRelay later publishes the row
    to Kafka and stamps `published_at`. This closes the "saved the row, crashed
    before publishing" gap: either both the business row and the event exist,
    or neither does. Delivery to Kafka is at-least-once, so consumers must be
    idempotent.
    """

    __tablename__ = "outbox_events"

    # Monotonic id gives the relay a stable publish order.
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    producer: Mapped[str] = mapped_column(String(64), nullable=False)  # owning service
    topic: Mapped[str] = mapped_column(String(128), nullable=False)
    event_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    payload: Mapped[str] = mapped_column(Text, nullable=False)  # JSON document
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        # The relay only ever scans unpublished rows for one producer.
        Index("ix_outbox_pending", "producer", "published_at", "id"),
    )
