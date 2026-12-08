"""Database access for transfer-service. Owns the `transfers` table."""
import uuid

from sqlalchemy import select
from sqlalchemy.orm import Session

from shared.config import get_settings
from shared.events import transfer_requested_event
from shared.models import Transfer, TransferStatus
from shared.outbox import add_outbox_event
from shared.schemas import TransferCreateRequest

PRODUCER_NAME = "transfer-service"


def create_transfer(db: Session, payload: TransferCreateRequest) -> Transfer:
    """
    Insert the transfer AND its transfer.requested outbox event in ONE
    transaction. The OutboxRelay publishes the event to Kafka afterwards, so a
    crash can never leave a saved transfer without its event (or vice versa).
    """
    transfer = Transfer(
        sender_account=payload.sender_account,
        receiver_account=payload.receiver_account,
        amount=payload.amount,
        currency=payload.currency,
        note=payload.note,
        status=TransferStatus.PENDING,
    )
    db.add(transfer)
    db.flush()  # assigns transfer.id without committing

    add_outbox_event(
        db,
        producer=PRODUCER_NAME,
        topic=get_settings().topic_transfer_requested,
        key=str(transfer.id),
        event=transfer_requested_event(
            transfer_id=transfer.id,
            sender_account=transfer.sender_account,
            receiver_account=transfer.receiver_account,
            amount=transfer.amount,
            currency=transfer.currency,
        ),
    )
    db.commit()
    db.refresh(transfer)
    return transfer


def get_transfer(db: Session, transfer_id: uuid.UUID) -> Transfer | None:
    return db.get(Transfer, transfer_id)


def list_transfers(db: Session, account: str | None, limit: int, offset: int) -> tuple[list[Transfer], int]:
    stmt = select(Transfer)
    if account:
        stmt = stmt.where(
            (Transfer.sender_account == account) | (Transfer.receiver_account == account)
        )
    total = len(db.execute(stmt).all())
    stmt = stmt.order_by(Transfer.created_at.desc()).limit(limit).offset(offset)
    items = list(db.execute(stmt).scalars().all())
    return items, total


def mark_processing(db: Session, transfer_id: uuid.UUID) -> Transfer | None:
    """PENDING -> PROCESSING only. Never regresses a COMPLETED/FAILED transfer
    (payment.started and payment.result travel on different topics, so the
    result can legitimately arrive first)."""
    transfer = db.get(Transfer, transfer_id)
    if transfer is None:
        return None
    if transfer.status == TransferStatus.PENDING:
        transfer.status = TransferStatus.PROCESSING
        db.commit()
        db.refresh(transfer)
    return transfer


def apply_payment_result(
    db: Session, transfer_id: uuid.UUID, success: bool, failure_reason: str | None
) -> Transfer | None:
    transfer = db.get(Transfer, transfer_id)
    if transfer is None:
        return None
    transfer.status = TransferStatus.COMPLETED if success else TransferStatus.FAILED
    transfer.failure_reason = None if success else failure_reason
    db.commit()
    db.refresh(transfer)
    return transfer
