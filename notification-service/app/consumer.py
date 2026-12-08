"""
Consumes `payment.result` and simulates sending a notification to the sender,
persisting a record of it for auditing / debugging via GET /api/v1/notifications.
"""
import logging
import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from shared.db import SessionLocal
from shared.models import Notification, NotificationStatus

from .notifier import build_failure_message, build_success_message, send_notification

logger = logging.getLogger(__name__)


async def handle_payment_result(event: dict[str, Any]) -> None:
    transfer_id = uuid.UUID(event["transfer_id"])
    status = event["status"]
    amount = event["amount"]
    currency = event["currency"]
    sender_account = event["sender_account"]
    receiver_account = event["receiver_account"]
    failure_reason = event.get("failure_reason")

    # At-least-once delivery: skip if this transfer was already notified.
    db = SessionLocal()
    try:
        if db.execute(select(Notification.id).where(Notification.transfer_id == transfer_id)).first():
            logger.info("Duplicate payment.result for transfer_id=%s ignored", transfer_id)
            return
    finally:
        db.close()

    # In this starter, "recipient" is just the sender's account identifier;
    # a real system would look up a verified email/phone from a user-profile store.
    recipient = sender_account

    if status == "SUCCESS":
        subject, message = build_success_message(str(transfer_id), amount, currency, receiver_account)
    else:
        subject, message = build_failure_message(str(transfer_id), amount, currency, failure_reason)

    sent = send_notification(recipient=recipient, subject=subject, message=message)

    db = SessionLocal()
    try:
        notification = Notification(
            transfer_id=transfer_id,
            channel="EMAIL",
            recipient=recipient,
            subject=subject,
            message=message,
            status=NotificationStatus.SENT if sent else NotificationStatus.FAILED,
        )
        db.add(notification)
        db.commit()
        db.refresh(notification)
        logger.info("Notification %s recorded for transfer_id=%s", notification.id, transfer_id)
    except IntegrityError:
        db.rollback()  # concurrent duplicate won the race
        logger.info("Concurrent duplicate for transfer_id=%s ignored", transfer_id)
    finally:
        db.close()
