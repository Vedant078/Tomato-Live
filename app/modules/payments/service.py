"""Payment webhook signature verification and transactional, monotonic processing."""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import time
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings, get_settings
from app.core.exceptions import ConflictError, NotFoundError, UnauthorizedError, ValidationError
from app.db.models import Order, OrderEvent, PaymentEvent, PaymentStatus
from app.modules.orders.schemas import MONEY_QUANT, format_decimal
from app.modules.payments.schemas import PaymentWebhookPayload, PaymentWebhookResponse

logger = logging.getLogger(__name__)

_TIMESTAMP_PATTERN = re.compile(r"^[0-9]+$")
_HEX_SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    *,
    now: int | None = None,
    settings: Settings | None = None,
) -> int:
    """Verify `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw_body>')>`.

    Returns the verified Unix timestamp (seconds) on success, or raises UnauthorizedError
    without exposing secrets, signatures, or raw payload contents.
    """
    if signature_header is None or not signature_header.strip():
        raise UnauthorizedError(
            "Webhook signature header is missing",
            error_code="MISSING_WEBHOOK_SIGNATURE",
        )

    parts: dict[str, str] = {}
    for segment in signature_header.split(","):
        piece = segment.strip()
        if not piece or "=" not in piece:
            raise UnauthorizedError(
                "Malformed webhook signature header",
                error_code="INVALID_WEBHOOK_SIGNATURE",
            )
        key, value = piece.split("=", 1)
        key = key.strip()
        value = value.strip()
        if key not in {"t", "v1"} or not value or key in parts:
            raise UnauthorizedError(
                "Malformed webhook signature header",
                error_code="INVALID_WEBHOOK_SIGNATURE",
            )
        parts[key] = value

    raw_timestamp = parts.get("t")
    raw_digest = parts.get("v1")
    if (
        raw_timestamp is None
        or raw_digest is None
        or not _TIMESTAMP_PATTERN.fullmatch(raw_timestamp)
        or not _HEX_SHA256_PATTERN.fullmatch(raw_digest)
    ):
        raise UnauthorizedError(
            "Malformed webhook signature header",
            error_code="INVALID_WEBHOOK_SIGNATURE",
        )

    cfg = settings or get_settings()
    timestamp = int(raw_timestamp)
    current_time = int(time.time()) if now is None else now
    if abs(current_time - timestamp) > cfg.webhook_tolerance_seconds:
        raise UnauthorizedError(
            "Webhook timestamp is outside the allowed tolerance window",
            error_code="WEBHOOK_TIMESTAMP_EXPIRED",
        )

    signed_payload = f"{raw_timestamp}.".encode("ascii") + raw_body
    expected_digest = hmac.new(
        cfg.payment_webhook_secret.get_secret_value().encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected_digest, raw_digest.lower()):
        raise UnauthorizedError(
            "Invalid webhook signature",
            error_code="INVALID_WEBHOOK_SIGNATURE",
        )

    return timestamp


def _is_payment_event_pk_conflict(exc: IntegrityError) -> bool:
    """Return True only when IntegrityError is a PK violation on payment_events."""
    orig = exc.orig
    if orig is None:
        return False
    # asyncpg attaches UniqueViolationError as orig.__cause__ under SQLAlchemy's adapter error.
    cause = getattr(orig, "__cause__", None) or orig
    return (
        getattr(cause, "sqlstate", None) == "23505"
        and getattr(cause, "constraint_name", None) == "pk_payment_events"
    )


def _canonical_event_payload(payload: PaymentWebhookPayload) -> dict[str, object]:
    """Build a JSONB-safe representation storing monetary values as exact Decimal strings."""
    return {
        "id": payload.id,
        "type": payload.type,
        "data": {
            "order_id": str(payload.data.order_id),
            "amount": format_decimal(payload.data.amount),
        },
    }


def _validate_duplicate_event_matches(
    existing: PaymentEvent,
    payload: PaymentWebhookPayload,
    webhook_amount: Decimal,
) -> None:
    if (
        existing.order_id != payload.data.order_id
        or existing.event_type != payload.type
        or existing.amount != webhook_amount
    ):
        raise ConflictError(
            "Payment event ID was already processed with different payload data",
            error_code="PAYMENT_EVENT_CONFLICT",
        )


async def _fetch_payment_event(session: AsyncSession, event_id: str) -> PaymentEvent | None:
    return (
        await session.execute(select(PaymentEvent).where(PaymentEvent.event_id == event_id))
    ).scalar_one_or_none()


async def process_payment_webhook(
    session: AsyncSession,
    payload: PaymentWebhookPayload,
) -> PaymentWebhookResponse:
    """Atomically record a verified payment event and apply monotonic payment status updates.

    Lock ordering & concurrency strategy:
    - Always locks the target `orders` row (`SELECT ... FOR UPDATE`) before inserting into
      `payment_events` or `order_events`, matching the project's global lock ordering
      (`orders` -> `riders` -> `dispatch_offers`) to prevent deadlocks.
    - Same-order concurrent deliveries (duplicate event_ids or success vs. failure races)
      serialize cleanly on the `orders` row lock.
    - Cross-order duplicate `event_id` races are caught strictly by PostgreSQL's
      `pk_payment_events` constraint (`sqlstate=23505`), rolled back, and validated against
      the committed event (returning HTTP 409 on payload mismatch).
    """
    webhook_amount = payload.data.amount.quantize(MONEY_QUANT)

    try:
        order = (
            await session.execute(
                select(Order).where(Order.id == payload.data.order_id).with_for_update()
            )
        ).scalar_one_or_none()
        if order is None:
            raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")

        existing = await _fetch_payment_event(session, payload.id)
        if existing is not None:
            _validate_duplicate_event_matches(existing, payload, webhook_amount)
            # Capture ORM values BEFORE rollback(), which expires attributes and would
            # otherwise trigger MissingGreenlet in async SQLAlchemy.
            order_id_str = str(order.id)
            current_payment_status = order.payment_status.value
            await session.rollback()
            return PaymentWebhookResponse(
                status="already_processed",
                event_id=payload.id,
                order_id=order_id_str,
                payment_status=current_payment_status,
            )

        if order.total != webhook_amount:
            raise ValidationError(
                "Webhook amount does not match order total",
                error_code="PAYMENT_AMOUNT_MISMATCH",
            )

        previous_payment_status = order.payment_status
        now = datetime.now(tz=UTC)
        response_status: Literal["processed", "already_processed", "ignored"] = "processed"
        audit_event_type = payload.type

        if payload.type == "payment.succeeded":
            if previous_payment_status in (PaymentStatus.PENDING, PaymentStatus.FAILED):
                order.payment_status = PaymentStatus.SUCCEEDED
                order.paid_at = now
            else:
                # Already SUCCEEDED: keep original paid_at timestamp intact.
                response_status = "ignored"
                audit_event_type = "payment.succeeded.ignored"
        else:
            # payload.type == "payment.failed"
            if previous_payment_status == PaymentStatus.PENDING:
                order.payment_status = PaymentStatus.FAILED
            else:
                # Monotonic invariant: never downgrade SUCCEEDED (or reapply FAILED).
                response_status = "ignored"
                audit_event_type = "payment.failed.ignored"

        session.add(
            PaymentEvent(
                event_id=payload.id,
                order_id=order.id,
                event_type=payload.type,
                amount=webhook_amount,
                processed_at=now,
                payload=_canonical_event_payload(payload),
            )
        )
        session.add(
            OrderEvent(
                order_id=order.id,
                actor_id=None,
                actor_role="payment_provider",
                from_status=order.status,
                to_status=order.status,
                event_type=audit_event_type,
                event_metadata={
                    "event_id": payload.id,
                    "amount": format_decimal(webhook_amount),
                    "previous_payment_status": previous_payment_status.value,
                    "new_payment_status": order.payment_status.value,
                },
            )
        )

        new_payment_status = order.payment_status.value
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if _is_payment_event_pk_conflict(exc):
            raced = await _fetch_payment_event(session, payload.id)
            if raced is not None:
                _validate_duplicate_event_matches(raced, payload, webhook_amount)
                current_order = (
                    await session.execute(select(Order).where(Order.id == payload.data.order_id))
                ).scalar_one_or_none()
                if current_order is not None:
                    return PaymentWebhookResponse(
                        status="already_processed",
                        event_id=payload.id,
                        order_id=str(current_order.id),
                        payment_status=current_order.payment_status.value,
                    )
        raise
    except Exception:
        await session.rollback()
        raise

    logger.info(
        "Processed payment webhook",
        extra={
            "event_id": payload.id,
            "order_id": str(payload.data.order_id),
            "event_type": payload.type,
            "result": response_status,
            "payment_status": new_payment_status,
        },
    )
    return PaymentWebhookResponse(
        status=response_status,
        event_id=payload.id,
        order_id=str(payload.data.order_id),
        payment_status=new_payment_status,
    )
