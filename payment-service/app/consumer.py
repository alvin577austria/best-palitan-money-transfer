"""
Consumes `transfer.requested`, simulates processing the payment, persists a
Payment record and a `payment.result` outbox event in ONE transaction.

Delivery from Kafka is at-least-once, so this handler is idempotent: payments
has a unique transfer_id, and a redelivered transfer.requested is skipped
(its result event is already in the outbox from the first, committed attempt).
"""
import logging
import uuid
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from shared.db import SessionLocal
from shared.events import payment_result_event, payment_started_event
from shared.kafka_utils import KafkaProducerClient
from shared.models import Payment, PaymentStatus
from shared.outbox import add_outbox_event

from .processor import process_payment

logger = logging.getLogger(__name__)

PRODUCER_NAME = "payment-service"


def make_handler(
    producer: KafkaProducerClient, topic_payment_started: str, topic_payment_result: str
):
    async def handle_transfer_requested(event: dict[str, Any]) -> None:
        transfer_id = uuid.UUID(event["transfer_id"])
        sender_account = event["sender_account"]
        receiver_account = event["receiver_account"]
        amount = Decimal(event["amount"])
        currency = event["currency"]

        db = SessionLocal()
        try:
            already = db.execute(
                select(Payment.id).where(Payment.transfer_id == transfer_id)
            ).first()
            if already is not None:
                logger.info("Duplicate transfer.requested for transfer_id=%s ignored", transfer_id)
                return

            logger.info(
                "Processing payment for transfer_id=%s amount=%s %s", transfer_id, amount, currency
            )

            # Informational status hint (PENDING -> PROCESSING). Deliberately NOT
            # via the outbox: losing it is harmless, and transfer-service never
            # lets it regress a final status. Never let it block the payment.
            try:
                await producer.send(
                    topic_payment_started,
                    payment_started_event(transfer_id=transfer_id),
                    key=str(transfer_id),
                )
            except Exception:  # noqa: BLE001
                logger.warning("Could not publish payment.started for %s", transfer_id, exc_info=True)

            result = process_payment(amount)

            payment = Payment(
                transfer_id=transfer_id,
                amount=amount,
                currency=currency,
                status=PaymentStatus.SUCCESS if result.success else PaymentStatus.FAILED,
                provider_reference=result.provider_reference,
                failure_reason=result.failure_reason,
            )
            db.add(payment)
            db.flush()  # assigns payment.id

            add_outbox_event(
                db,
                producer=PRODUCER_NAME,
                topic=topic_payment_result,
                key=str(transfer_id),
                event=payment_result_event(
                    transfer_id=payment.transfer_id,
                    payment_id=payment.id,
                    status="SUCCESS" if result.success else "FAILED",
                    amount=amount,
                    currency=currency,
                    provider_reference=result.provider_reference,
                    sender_account=sender_account,
                    receiver_account=receiver_account,
                    failure_reason=result.failure_reason,
                ),
            )
            db.commit()  # payment + outbox event land together, or not at all
            logger.info(
                "Payment %s for transfer_id=%s -> %s", payment.id, transfer_id, payment.status.value
            )
        except IntegrityError:
            # Lost a race with a concurrent duplicate delivery; the winner has
            # already committed the payment and its outbox event.
            db.rollback()
            logger.info("Concurrent duplicate for transfer_id=%s ignored", transfer_id)
        finally:
            db.close()

    return handle_transfer_requested
