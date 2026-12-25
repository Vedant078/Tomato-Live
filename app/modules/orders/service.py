"""Order creation service with exact Decimal accounting and DB-enforced idempotency."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, NotFoundError, UnauthorizedError, ValidationError
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import (
    Actor,
    IdempotencyKey,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
)
from app.modules.orders.schemas import (
    MAX_MONEY_VALUE,
    MONEY_QUANT,
    CreateOrderRequest,
    LocationPayload,
    OrderItemSnapshot,
    OrderResponse,
    format_decimal,
)

logger = logging.getLogger(__name__)


def compute_request_hash(payload: CreateOrderRequest) -> str:
    """Compute a deterministic SHA-256 hash over the normalized order request."""
    canonical: dict[str, Any] = {
        "restaurant_id": str(payload.restaurant_id),
        "items": (
            [
                {
                    "name": item.name,
                    "price": format_decimal(item.price),
                    "quantity": item.quantity,
                }
                for item in payload.items
            ]
            if payload.items is not None
            else None
        ),
        "total": format_decimal(payload.total) if payload.total is not None else None,
        "delivery_location": (
            {"lat": payload.delivery_location.lat, "lng": payload.delivery_location.lng}
            if payload.delivery_location is not None
            else None
        ),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _calculate_order_totals(
    payload: CreateOrderRequest,
) -> tuple[Decimal, list[OrderItemSnapshot]]:
    """Compute authoritative server-side total and immutable item snapshots using Decimal."""
    if payload.items is None:
        assert payload.total is not None
        return payload.total.quantize(MONEY_QUANT), []

    snapshots: list[OrderItemSnapshot] = []
    computed_total = Decimal("0.00")
    for item in payload.items:
        line_total = (item.price * item.quantity).quantize(MONEY_QUANT)
        computed_total += line_total
        if line_total >= MAX_MONEY_VALUE or computed_total >= MAX_MONEY_VALUE:
            raise ValidationError(
                "Computed order total exceeds maximum supported amount",
                error_code="ORDER_TOTAL_OUT_OF_RANGE",
            )
        snapshots.append(
            OrderItemSnapshot(
                name=item.name,
                unit_price=format_decimal(item.price),
                quantity=item.quantity,
                line_total=format_decimal(line_total),
            )
        )

    computed_total = computed_total.quantize(MONEY_QUANT)

    if payload.total is not None and payload.total != computed_total:
        raise ValidationError(
            "Supplied total does not match computed item total",
            error_code="ORDER_TOTAL_MISMATCH",
        )

    return computed_total, snapshots


def _is_idempotency_pk_conflict(exc: IntegrityError) -> bool:
    """Return True only when IntegrityError is a PK violation on idempotency_keys."""
    orig = exc.orig
    if orig is None:
        return False
    # asyncpg wraps UniqueViolationError as orig.__cause__ under SQLAlchemy's adapter error.
    cause = getattr(orig, "__cause__", None) or orig
    return (
        getattr(cause, "sqlstate", None) == "23505"
        and getattr(cause, "constraint_name", None) == "pk_idempotency_keys"
    )


def _resolve_idempotency_record(
    existing: IdempotencyKey, request_hash: str
) -> tuple[int, dict[str, Any]]:
    if existing.request_hash != request_hash:
        raise ConflictError(
            "Idempotency-Key was already used with a different request payload",
            error_code="IDEMPOTENCY_KEY_CONFLICT",
        )
    return existing.status_code, existing.response_body


async def _fetch_idempotency_key(
    session: AsyncSession,
    actor_id: uuid.UUID,
    key: str,
) -> IdempotencyKey | None:
    stmt = select(IdempotencyKey).where(
        IdempotencyKey.actor_id == actor_id,
        IdempotencyKey.key == key,
    )
    return (await session.execute(stmt)).scalar_one_or_none()


def _serialize_order_response(
    order: Order,
    snapshots: list[OrderItemSnapshot],
) -> dict[str, Any]:
    return OrderResponse(
        id=str(order.id),
        status=order.status.value,
        payment_status=order.payment_status.value,
        total=format_decimal(order.total),
        customer_id=str(order.customer_id),
        restaurant_id=str(order.restaurant_id),
        rider_id=str(order.rider_id) if order.rider_id is not None else None,
        items=snapshots,
        pickup_location=LocationPayload(lat=order.pickup_lat, lng=order.pickup_lng),
        delivery_location=LocationPayload(lat=order.delivery_lat, lng=order.delivery_lng),
        eta_seconds=order.eta_seconds,
        created_at=order.created_at.isoformat(),
    ).model_dump()


async def create_order(
    session: AsyncSession,
    customer: AuthenticatedUser,
    payload: CreateOrderRequest,
    idempotency_key: str,
) -> tuple[int, dict[str, Any]]:
    """Create a PLACED order idempotently with its initial event in one transaction.

    Concurrency strategy:
    - Fast-path lookup returns stored responses for already-committed duplicate keys.
    - Order, initial OrderEvent, and IdempotencyKey are inserted and committed together
      in one transaction so an order can never commit without its idempotency record.
    - If two concurrent requests pass the fast-path lookup with the same (actor_id, key),
      PostgreSQL's composite primary key pk_idempotency_keys allows exactly one commit and
      rejects the loser with IntegrityError. The loser rolls back cleanly (removing its
      uncommitted order and event), re-reads the committed row, and returns the original
      response for matching payloads or HTTP 409 for conflicting payloads.
    """
    try:
        customer_id = uuid.UUID(customer.user_id)
    except ValueError as exc:
        raise UnauthorizedError(
            "Invalid authentication token", error_code="INVALID_TOKEN"
        ) from exc
    request_hash = compute_request_hash(payload)

    existing = await _fetch_idempotency_key(session, customer_id, idempotency_key)
    if existing is not None:
        return _resolve_idempotency_record(existing, request_hash)

    actor_role = (
        await session.execute(select(Actor.role).where(Actor.id == customer_id))
    ).scalar_one_or_none()
    if actor_role != UserRole.CUSTOMER:
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    restaurant = (
        await session.execute(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    ).scalar_one_or_none()
    if restaurant is None:
        raise NotFoundError("Restaurant not found", error_code="RESTAURANT_NOT_FOUND")

    order_total, snapshots = _calculate_order_totals(payload)
    delivery_lat = (
        payload.delivery_location.lat if payload.delivery_location is not None else restaurant.lat
    )
    delivery_lng = (
        payload.delivery_location.lng if payload.delivery_location is not None else restaurant.lng
    )

    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        rider_id=None,
        status=OrderStatus.PLACED,
        payment_status=PaymentStatus.PENDING,
        total=order_total,
        items=[item.model_dump() for item in snapshots],
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
    )

    try:
        session.add(order)
        await session.flush()

        response_body = _serialize_order_response(order, snapshots)
        status_code = 201

        session.add(
            OrderEvent(
                order_id=order.id,
                actor_id=customer_id,
                actor_role=customer.role.value,
                from_status=None,
                to_status=OrderStatus.PLACED,
                event_type="order.created",
                event_metadata={
                    "total": format_decimal(order_total),
                    "item_count": len(snapshots),
                },
            )
        )
        session.add(
            IdempotencyKey(
                actor_id=customer_id,
                key=idempotency_key,
                request_hash=request_hash,
                status_code=status_code,
                response_body=response_body,
                order_id=order.id,
            )
        )
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if _is_idempotency_pk_conflict(exc):
            raced = await _fetch_idempotency_key(session, customer_id, idempotency_key)
            if raced is not None:
                return _resolve_idempotency_record(raced, request_hash)
        raise
    except Exception:
        await session.rollback()
        raise

    logger.info(
        "Order created",
        extra={
            "order_id": str(order.id),
            "customer_id": str(customer_id),
            "restaurant_id": str(restaurant.id),
        },
    )
    return status_code, response_body
