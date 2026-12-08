"""
Payment simulation logic.

This stands in for a real acquiring bank / card network / PSP integration.
It deliberately introduces a couple of realistic failure modes so the rest
of the pipeline (status updates, notifications) has something interesting
to react to:

  - amounts above `payment_max_amount` are declined as over-limit
  - a small random percentage of otherwise-valid payments are declined,
    simulating a provider-side decline
"""
import random
import uuid
from dataclasses import dataclass
from decimal import Decimal

from shared.config import get_settings

settings = get_settings()


@dataclass
class PaymentResult:
    success: bool
    provider_reference: str
    failure_reason: str | None = None


def process_payment(amount: Decimal) -> PaymentResult:
    provider_reference = f"SIM-{uuid.uuid4().hex[:12].upper()}"

    if amount <= 0:
        return PaymentResult(False, provider_reference, "INVALID_AMOUNT")

    if amount > Decimal(str(settings.payment_max_amount)):
        return PaymentResult(False, provider_reference, "AMOUNT_LIMIT_EXCEEDED")

    if random.random() < settings.payment_random_failure_rate:
        return PaymentResult(False, provider_reference, "PROVIDER_DECLINED")

    return PaymentResult(True, provider_reference, None)
