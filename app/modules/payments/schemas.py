"""Pydantic schemas for signed payment provider webhook events."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.modules.orders.schemas import parse_money_decimal

PaymentEventType = Literal["payment.succeeded", "payment.failed"]


class PaymentWebhookData(BaseModel):
    """Data payload inside a payment webhook event."""

    model_config = ConfigDict(extra="ignore")

    order_id: uuid.UUID
    amount: Decimal

    @field_validator("amount", mode="before")
    @classmethod
    def _validate_amount(cls, value: object) -> Decimal:
        return parse_money_decimal(value)


class PaymentWebhookPayload(BaseModel):
    """Validated payment provider webhook event payload."""

    model_config = ConfigDict(extra="ignore")

    id: str = Field(min_length=1, max_length=255)
    type: PaymentEventType
    data: PaymentWebhookData

    @field_validator("id", mode="before")
    @classmethod
    def _strip_event_id(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                raise ValueError("Event id must not be empty")
            return stripped
        return value


class PaymentWebhookResponse(BaseModel):
    """Response returned by POST /api/payments/webhook."""

    status: Literal["processed", "already_processed", "ignored"]
    event_id: str
    order_id: str
    payment_status: str
