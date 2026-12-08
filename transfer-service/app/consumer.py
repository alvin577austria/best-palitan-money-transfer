"""
Background consumers that keep transfer status in sync with payment-service.

  payment.started -> PENDING    -> PROCESSING   (guarded: never regresses a final status)
  payment.result  -> PROCESSING -> COMPLETED / FAILED

Each runs under its own consumer group, so each also receives every message
independently of notification-service. Both handlers are idempotent, which
matters because the outbox delivers at-least-once.
"""
import logging
import uuid
from typing import Any

from shared.db import SessionLocal

from . import crud

logger = logging.getLogger(__name__)


async def handle_payment_started(event: dict[str, Any]) -> None:
    transfer_id = uuid.UUID(event["transfer_id"])

    db = SessionLocal()
    try:
        transfer = crud.mark_processing(db, transfer_id=transfer_id)
        if transfer is None:
            logger.warning("payment.started for unknown transfer_id=%s", transfer_id)
        else:
            logger.info("Transfer %s is now status=%s", transfer_id, transfer.status)
    finally:
        db.close()


async def handle_payment_result(event: dict[str, Any]) -> None:
    transfer_id = uuid.UUID(event["transfer_id"])
    status = event["status"]
    failure_reason = event.get("failure_reason")

    db = SessionLocal()
    try:
        transfer = crud.apply_payment_result(
            db,
            transfer_id=transfer_id,
            success=(status == "SUCCESS"),
            failure_reason=failure_reason,
        )
        if transfer is None:
            logger.warning("payment.result for unknown transfer_id=%s", transfer_id)
        else:
            logger.info("Transfer %s updated to status=%s", transfer_id, transfer.status)
    finally:
        db.close()
