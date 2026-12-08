"""
Pydantic (v2) request/response models shared by the FastAPI services.
"""
import uuid
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field, field_validator

from shared.models import NotificationStatus, PaymentStatus, TransferStatus


# ---------------------------------------------------------------------------
# Transfer (transfer-service)
# ---------------------------------------------------------------------------
class TransferCreateRequest(BaseModel):
    sender_account: str = Field(..., min_length=1, max_length=64)
    receiver_account: str = Field(..., min_length=1, max_length=64)
    amount: Decimal = Field(..., gt=0, description="Amount to transfer, must be > 0")
    currency: str = Field(default="USD", min_length=3, max_length=3)
    note: str | None = Field(default=None, max_length=500)

    @field_validator("currency")
    @classmethod
    def upper_currency(cls, v: str) -> str:
        return v.upper()

    @field_validator("sender_account", "receiver_account")
    @classmethod
    def not_blank(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("must not be blank")
        return v


class TransferResponse(BaseModel):
    id: uuid.UUID
    sender_account: str
    receiver_account: str
    amount: Decimal
    currency: str
    note: str | None
    status: TransferStatus
    failure_reason: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class TransferListResponse(BaseModel):
    items: list[TransferResponse]
    count: int


# ---------------------------------------------------------------------------
# Payment (payment-service)
# ---------------------------------------------------------------------------
class PaymentResponse(BaseModel):
    id: uuid.UUID
    transfer_id: uuid.UUID
    amount: Decimal
    currency: str
    status: PaymentStatus
    provider_reference: str
    failure_reason: str | None
    created_at: datetime

    model_config = {"from_attributes": True}


# ---------------------------------------------------------------------------
# Notification (notification-service)
# ---------------------------------------------------------------------------
class NotificationResponse(BaseModel):
    id: uuid.UUID
    transfer_id: uuid.UUID
    channel: str
    recipient: str
    subject: str
    message: str
    status: NotificationStatus
    created_at: datetime

    model_config = {"from_attributes": True}
