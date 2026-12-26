"""Pydantic request and response schemas for M8 AI support and ops delays."""

from __future__ import annotations

import uuid
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class SupportAskRequest(BaseModel):
    """Strict input contract for POST /api/support/ask."""

    model_config = ConfigDict(extra="forbid")

    order_id: uuid.UUID | None = None
    question: str = Field(min_length=1, max_length=1000)

    @field_validator("question", mode="before")
    @classmethod
    def _strip_question(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                raise ValueError("question must not be empty")
            return stripped
        return value


class SupportAskResponse(BaseModel):
    """Grounded response returned by POST /api/support/ask."""

    order_id: str | None = None
    answer: str
    status: str | None = None
    payment_status: str | None = None
    delay_reason: str | None = None
    eta_seconds: int | None = None
    provider_used: Literal["gemini", "openai", "deterministic_fallback"]
    tools_called: list[str]
    grounded_facts: dict[str, Any] = Field(default_factory=dict)


class DelayReasonCount(BaseModel):
    """Aggregate count of orders grouped by classified delay reason."""

    delay_reason: str
    count: int


class DelayedOrderItem(BaseModel):
    """PII-free operational summary of an order with a stored delay reason."""

    order_id: str
    status: str
    payment_status: str
    delay_reason: str
    eta_seconds: int | None = None
    restaurant_id: str
    rider_id: str | None = None
    updated_at: str | None = None


class DelaySummaryResponse(BaseModel):
    """Response returned by admin-only GET /api/ops/delays."""

    counts: list[DelayReasonCount]
    orders: list[DelayedOrderItem]
