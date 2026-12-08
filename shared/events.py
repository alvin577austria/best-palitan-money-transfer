"""
Kafka event contracts shared between producers and consumers.

Keeping these as plain dict-builders (rather than a heavier schema-registry
setup) keeps the local starter simple; swap in Avro/Protobuf + a schema
registry later without touching service logic much.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def transfer_requested_event(
    *,
    transfer_id: uuid.UUID,
    sender_account: str,
    receiver_account: str,
    amount: Decimal,
    currency: str,
) -> dict[str, Any]:
    """Published by transfer-service, consumed by payment-service."""
    return {
        "event_type": "transfer.requested",
        "occurred_at": _now_iso(),
        "transfer_id": str(transfer_id),
        "sender_account": sender_account,
        "receiver_account": receiver_account,
        "amount": str(amount),
        "currency": currency,
    }


def payment_result_event(
    *,
    transfer_id: uuid.UUID,
    payment_id: uuid.UUID,
    status: Literal["SUCCESS", "FAILED"],
    amount: Decimal,
    currency: str,
    provider_reference: str,
    receiver_account: str,
    sender_account: str,
    failure_reason: str | None = None,
) -> dict[str, Any]:
    """Published by payment-service, consumed by transfer-service and notification-service."""
    return {
        "event_type": "payment.result",
        "occurred_at": _now_iso(),
        "transfer_id": str(transfer_id),
        "payment_id": str(payment_id),
        "status": status,
        "amount": str(amount),
        "currency": currency,
        "provider_reference": provider_reference,
        "sender_account": sender_account,
        "receiver_account": receiver_account,
        "failure_reason": failure_reason,
    }


def payment_started_event(*, transfer_id: uuid.UUID) -> dict[str, Any]:
    """
    Published by payment-service the moment it picks a transfer up.
    transfer-service uses it to move PENDING -> PROCESSING.
    """
    return {
        "event_type": "payment.started",
        "occurred_at": _now_iso(),
        "transfer_id": str(transfer_id),
    }
