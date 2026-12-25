"""Public HMAC-signed payment webhook route (M2)."""

from __future__ import annotations

import json
from decimal import Decimal

from fastapi import APIRouter, Depends, Header, Request
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppException, ValidationError
from app.db.session import get_db_session
from app.modules.payments.schemas import PaymentWebhookPayload, PaymentWebhookResponse
from app.modules.payments.service import process_payment_webhook, verify_webhook_signature

router = APIRouter(prefix="/api/payments", tags=["payments"])


def _reject_json_constant(constant: str) -> None:
    raise ValueError(f"Invalid JSON constant: {constant}")


def _parse_webhook_payload(raw_body: bytes) -> PaymentWebhookPayload:
    """Parse raw JSON with parse_float=Decimal and validate webhook payload structure."""
    if not raw_body:
        raise AppException(
            "Request body must be valid JSON",
            error_code="INVALID_JSON",
            status_code=400,
        )
    try:
        parsed = json.loads(
            raw_body,
            parse_float=Decimal,
            parse_constant=_reject_json_constant,
        )
    except (ValueError, UnicodeDecodeError) as exc:
        raise AppException(
            "Request body must be valid JSON",
            error_code="INVALID_JSON",
            status_code=400,
        ) from exc

    if not isinstance(parsed, dict):
        raise ValidationError(
            "Request body must be a JSON object",
            error_code="VALIDATION_ERROR",
        )

    try:
        return PaymentWebhookPayload.model_validate(parsed)
    except PydanticValidationError as exc:
        errors = [{**err, "loc": ("body", *err.get("loc", ()))} for err in exc.errors()]
        raise RequestValidationError(errors) from exc


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {"schema": PaymentWebhookPayload.model_json_schema()}
            },
        }
    },
)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> PaymentWebhookResponse:
    """Verify HMAC-SHA256 signature over raw bytes and process payment webhook idempotently."""
    raw_body = await request.body()
    # Always verify signature before trusting or parsing the payload or touching the DB.
    verify_webhook_signature(raw_body, x_signature)
    payload = _parse_webhook_payload(raw_body)
    return await process_payment_webhook(session=session, payload=payload)
