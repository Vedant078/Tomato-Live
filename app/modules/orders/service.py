"""Order creation service with exact Decimal accounting and DB-enforced idempotency."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import (
    AppException,
    ConflictError,
    ForbiddenError,
    NotFoundError,
    UnauthorizedError,
    ValidationError,
)
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import (
    Actor,
    DispatchOffer,
    DispatchOfferStatus,
    DispatchOutbox,
    IdempotencyKey,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.modules.orders.schemas import (
    MAX_MONEY_VALUE,
    MONEY_QUANT,
    CreateOrderRequest,
    LocationPayload,
    OrderDetailResponse,
    OrderItemSnapshot,
    OrderResponse,
    UpdateOrderStatusRequest,
    format_decimal,
)
from app.modules.orders.state_machine import get_allowed_roles, is_terminal_status
from app.modules.orders.tracking import publish_tracking_event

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


def _parse_actor_uuid(actor: AuthenticatedUser) -> uuid.UUID:
    try:
        return uuid.UUID(actor.user_id)
    except ValueError as exc:
        raise UnauthorizedError(
            "Invalid authentication token", error_code="INVALID_TOKEN"
        ) from exc


def _assert_order_access(order: Order, actor: AuthenticatedUser, actor_id: uuid.UUID) -> None:
    """Enforce resource-level ownership/visibility rules for GET and status mutations."""
    if actor.role == UserRole.ADMIN:
        return
    if actor.role == UserRole.CUSTOMER and order.customer_id == actor_id:
        return
    if actor.role == UserRole.RESTAURANT and order.restaurant_id == actor_id:
        return
    if actor.role == UserRole.RIDER and order.rider_id is not None and order.rider_id == actor_id:
        return
    raise ForbiddenError(
        "You do not have permission to access this order",
        error_code="FORBIDDEN",
    )


def _format_optional_timestamp(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _serialize_order_detail_response(order: Order) -> dict[str, Any]:
    snapshots = [OrderItemSnapshot.model_validate(item) for item in (order.items or ())]
    return OrderDetailResponse(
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
        delay_reason=order.delay_reason,
        cancel_reason=order.cancel_reason,
        paid_at=_format_optional_timestamp(order.paid_at),
        accepted_at=_format_optional_timestamp(order.accepted_at),
        ready_at=_format_optional_timestamp(order.ready_at),
        picked_up_at=_format_optional_timestamp(order.picked_up_at),
        delivered_at=_format_optional_timestamp(order.delivered_at),
        cancelled_at=_format_optional_timestamp(order.cancelled_at),
        updated_at=_format_optional_timestamp(order.updated_at),
    ).model_dump()


async def _release_rider_capacity(session: AsyncSession, rider_id: uuid.UUID) -> None:
    """Lock the assigned rider row (after orders row) and decrement active_order_count.

    Raises AppException (500, RIDER_CAPACITY_INCONSISTENT) when the assigned rider is
    missing or already has active_order_count <= 0 so the transaction rolls back cleanly.
    """
    rider = (
        await session.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    ).scalar_one_or_none()
    if rider is None:
        logger.error(
            "Assigned rider record missing while releasing capacity",
            extra={"rider_id": str(rider_id)},
        )
        raise AppException(
            "Rider assignment state is inconsistent",
            error_code="RIDER_CAPACITY_INCONSISTENT",
            status_code=500,
        )
    if rider.active_order_count <= 0:
        logger.error(
            "Rider active_order_count already zero or negative while releasing capacity",
            extra={"rider_id": str(rider_id), "active_order_count": rider.active_order_count},
        )
        raise AppException(
            "Rider capacity state is inconsistent",
            error_code="RIDER_CAPACITY_INCONSISTENT",
            status_code=500,
        )
    rider.active_order_count -= 1


async def _cancel_pending_offers(
    session: AsyncSession,
    order_id: uuid.UUID,
    now: datetime,
) -> int:
    """Lock and cancel all PENDING dispatch offers for `order_id` (after orders & riders)."""
    pending_offers = (
        await session.execute(
            select(DispatchOffer)
            .where(
                DispatchOffer.order_id == order_id,
                DispatchOffer.status == DispatchOfferStatus.PENDING,
            )
            .with_for_update()
        )
    ).scalars().all()
    for offer in pending_offers:
        offer.status = DispatchOfferStatus.CANCELLED
        offer.responded_at = now
    return len(pending_offers)


async def get_order_by_id(
    session: AsyncSession,
    actor: AuthenticatedUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Retrieve a single order if the authenticated actor is authorized to view it."""
    actor_id = _parse_actor_uuid(actor)
    order = (
        await session.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")
    _assert_order_access(order, actor, actor_id)
    return _serialize_order_detail_response(order)


async def transition_order_status(
    session: AsyncSession,
    actor: AuthenticatedUser,
    order_id: uuid.UUID,
    payload: UpdateOrderStatusRequest,
    *,
    redis_client: Redis | None = None,
) -> dict[str, Any]:
    """Validate and apply an order state transition atomically under strict lock ordering.

    Global lock order: `orders` -> `riders` -> `dispatch_offers`.
    Side effects:
    - PLACED -> ACCEPTED requires payment_status == SUCCEEDED.
    - ACCEPTED -> READY writes exactly one DispatchOutbox row in the same transaction.
    - PICKED_UP -> DELIVERED releases assigned rider capacity if present.
    - * -> CANCELLED releases assigned rider capacity and cancels PENDING offers.
    """
    actor_id = _parse_actor_uuid(actor)
    target_status = payload.status

    try:
        actor_role = (
            await session.execute(select(Actor.role).where(Actor.id == actor_id))
        ).scalar_one_or_none()
        if actor_role != actor.role:
            raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

        order = (
            await session.execute(select(Order).where(Order.id == order_id).with_for_update())
        ).scalar_one_or_none()
        if order is None:
            raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")

        # Check ownership before inspecting transition rules so callers cannot probe
        # the status of orders they do not own.
        _assert_order_access(order, actor, actor_id)

        previous_status = order.status
        if is_terminal_status(previous_status):
            raise ConflictError(
                f"Cannot transition order from terminal status {previous_status.value}",
                error_code="INVALID_STATE_TRANSITION",
            )

        allowed_roles = get_allowed_roles(previous_status, target_status)
        if allowed_roles is None:
            raise ConflictError(
                f"Cannot transition order from {previous_status.value} to {target_status.value}",
                error_code="INVALID_STATE_TRANSITION",
            )

        if actor.role not in allowed_roles:
            raise ForbiddenError(
                f"Role {actor.role.value} cannot transition order from "
                f"{previous_status.value} to {target_status.value}",
                error_code="FORBIDDEN",
            )

        if (
            target_status == OrderStatus.ACCEPTED
            and order.payment_status != PaymentStatus.SUCCEEDED
        ):
            raise ConflictError(
                "Order cannot be accepted before payment succeeds",
                error_code="PAYMENT_REQUIRED",
            )

        now = datetime.now(tz=UTC)
        metadata: dict[str, Any] = {}
        rider_released = False
        cancelled_offers_count = 0

        if target_status == OrderStatus.ACCEPTED:
            order.accepted_at = now
        elif target_status == OrderStatus.READY:
            order.ready_at = now
            session.add(DispatchOutbox(order_id=order.id, published=False))
            metadata["outbox_created"] = True
        elif target_status == OrderStatus.PICKED_UP:
            order.picked_up_at = now
        elif target_status == OrderStatus.DELIVERED:
            order.delivered_at = now
            order.eta_seconds = 0
            if order.rider_id is not None:
                await _release_rider_capacity(session, order.rider_id)
                rider_released = True
                metadata["rider_released"] = True
        elif target_status == OrderStatus.CANCELLED:
            order.cancelled_at = now
            order.cancel_reason = payload.reason
            if payload.reason is not None:
                metadata["reason"] = payload.reason
            if order.rider_id is not None:
                await _release_rider_capacity(session, order.rider_id)
                rider_released = True
            cancelled_offers_count = await _cancel_pending_offers(session, order.id, now)
            metadata["rider_released"] = rider_released
            metadata["cancelled_offers_count"] = cancelled_offers_count

        order.status = target_status
        order.updated_at = now

        session.add(
            OrderEvent(
                order_id=order.id,
                actor_id=actor_id,
                actor_role=actor.role.value,
                from_status=previous_status,
                to_status=target_status,
                event_type=f"order.{target_status.value.lower()}",
                event_metadata=metadata,
            )
        )

        response_body = _serialize_order_detail_response(order)
        await session.commit()
    except Exception:
        await session.rollback()
        raise

    logger.info(
        "Order status transitioned",
        extra={
            "order_id": str(order_id),
            "actor_id": str(actor_id),
            "actor_role": actor.role.value,
            "from_status": previous_status.value,
            "to_status": target_status.value,
        },
    )
    # Publish tracking wake-up hint strictly AFTER commit; failures never affect the order.
    await publish_tracking_event(redis_client, order_id, "order.updated")
    return response_body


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
    customer_id = _parse_actor_uuid(customer)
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
