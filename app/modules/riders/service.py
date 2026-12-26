"""Rider location heartbeat service coordinating PostgreSQL and Redis GEO updates."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.exceptions import ConflictError, ForbiddenError, NotFoundError, UnauthorizedError
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import (
    Actor,
    DispatchOffer,
    DispatchOfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    Rider,
)
from app.modules.orders.schemas import format_decimal
from app.modules.orders.tracking import publish_active_orders_location, publish_tracking_event
from app.modules.riders.availability import is_rider_online
from app.modules.riders.schemas import (
    AcceptOfferResponse,
    OfferLocationPayload,
    RiderLocationResponse,
    RiderLocationUpdateRequest,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.redis_client.geo import (
    restore_rider_location_if_matches,
    update_rider_location,
    validate_coordinates,
)

logger = logging.getLogger(__name__)


def _parse_actor_uuid(actor: AuthenticatedUser) -> uuid.UUID:
    try:
        return uuid.UUID(actor.user_id)
    except ValueError as exc:
        raise UnauthorizedError(
            "Invalid authentication token", error_code="INVALID_TOKEN"
        ) from exc


async def _restore_previous_redis_location(
    redis_client: Redis,
    rider_id: uuid.UUID,
    expected_timestamp: datetime,
    prev_lat: float | None,
    prev_lng: float | None,
    prev_last_seen_at: datetime | None,
) -> None:
    """Best-effort atomic compare-and-restore reverting Redis only if it still holds our write.

    Uses a Redis Lua script checking `HGET tomato:riders:last_seen rider_id == expected_timestamp`
    so a late compensation after PostgreSQL rollback cannot overwrite a newer successful heartbeat.
    """
    try:
        await restore_rider_location_if_matches(
            redis_client,
            rider_id,
            expected_timestamp,
            prev_lat=prev_lat,
            prev_lng=prev_lng,
            prev_timestamp=prev_last_seen_at,
        )
    except Exception as exc:
        logger.error(
            "Compensating Redis rollback failed for rider location update",
            extra={"rider_id": str(rider_id), "error_type": type(exc).__name__},
        )


async def update_rider_heartbeat(
    session: AsyncSession,
    redis_client: Redis,
    actor: AuthenticatedUser,
    rider_id: uuid.UUID,
    payload: RiderLocationUpdateRequest,
) -> RiderLocationResponse:
    """Validate and persist a rider location heartbeat to PostgreSQL and Redis GEO.

    Consistency strategy (PostgreSQL and Redis do not share a two-phase commit protocol,
    so cross-system compensation is best-effort rather than fully atomic):
    1. Validate coordinates before touching either store.
    2. Enforce role/ownership (`rider` matching `rider_id`, or `admin`) and confirm actor
       exists in PostgreSQL with matching role.
    3. Lock the target `riders` row (`SELECT ... FOR UPDATE`), snapshot previous committed
       location fields, apply new coordinates + `last_seen_at` + `is_online=True`, and flush.
       (Serializes concurrent pings from the same rider; never alters capacity/active count.)
    4. Write to Redis GEO + last-seen hash using the exact same coordinates and timestamp.
       On Redis failure, roll back PostgreSQL and re-raise `RedisUnavailableError` (503).
    5. Commit PostgreSQL. On commit failure, roll back PostgreSQL (safely logged if rollback
       itself fails) and run an atomic Redis Lua compare-and-restore guarded by this request's
       heartbeat timestamp so a failed older request cannot overwrite a newer successful write.
    """
    lat_val, lng_val = validate_coordinates(payload.lat, payload.lng)
    actor_id = _parse_actor_uuid(actor)

    if actor.role == UserRole.RIDER and actor_id != rider_id:
        raise ForbiddenError(
            "You cannot update another rider's location",
            error_code="FORBIDDEN",
        )
    if actor.role not in (UserRole.RIDER, UserRole.ADMIN):
        raise ForbiddenError(
            "You do not have permission to update rider locations",
            error_code="FORBIDDEN",
        )

    redis_write_started = False
    prev_lat: float | None = None
    prev_lng: float | None = None
    prev_last_seen_at: datetime | None = None
    now = datetime.now(tz=UTC)

    try:
        db_role = (
            await session.execute(select(Actor.role).where(Actor.id == actor_id))
        ).scalar_one_or_none()
        if db_role != actor.role:
            raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

        rider = (
            await session.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
        ).scalar_one_or_none()
        if rider is None:
            raise NotFoundError("Rider not found", error_code="RIDER_NOT_FOUND")

        prev_lat = rider.last_lat
        prev_lng = rider.last_lng
        prev_last_seen_at = rider.last_seen_at

        rider.last_lat = lat_val
        rider.last_lng = lng_val
        rider.last_seen_at = now
        # Availability is independent of active_order_count / capacity.
        rider.is_online = True
        rider.updated_at = now
        await session.flush()

        # Treat Redis write as potentially applied once invoked (even on response loss).
        redis_write_started = True
        await update_rider_location(
            redis_client,
            rider.id,
            lat_val,
            lng_val,
            timestamp=now,
        )

        await session.commit()
    except Exception:
        try:
            await session.rollback()
        except Exception as rollback_exc:
            logger.error(
                "Database rollback failed while aborting rider location update",
                extra={"rider_id": str(rider_id), "error_type": type(rollback_exc).__name__},
            )
        finally:
            if redis_write_started:
                await _restore_previous_redis_location(
                    redis_client,
                    rider_id,
                    now,
                    prev_lat,
                    prev_lng,
                    prev_last_seen_at,
                )
        raise

    threshold = get_settings().rider_offline_threshold_seconds
    # Publish post-commit location hints for all active orders assigned to this rider.
    await publish_active_orders_location(session, redis_client, rider_id)
    return RiderLocationResponse(
        rider_id=str(rider_id),
        lat=lat_val,
        lng=lng_val,
        heading=payload.heading,
        speed_mps=payload.speed_mps,
        is_online=True,
        last_seen_at=now.isoformat(),
        offline_threshold_seconds=threshold,
    )


def _assert_rider_access(
    actor: AuthenticatedUser, actor_id: uuid.UUID, rider_id: uuid.UUID
) -> None:
    if actor.role == UserRole.RIDER and actor_id != rider_id:
        raise ForbiddenError(
            "You cannot access another rider's resources",
            error_code="FORBIDDEN",
        )
    if actor.role not in (UserRole.RIDER, UserRole.ADMIN):
        raise ForbiddenError(
            "You do not have permission to access rider resources",
            error_code="FORBIDDEN",
        )


def _extract_pg_error_info(exc: IntegrityError) -> tuple[str | None, str | None]:
    orig = exc.orig
    if orig is None:
        return None, None
    cause = getattr(orig, "__cause__", None) or orig
    return getattr(cause, "sqlstate", None), getattr(cause, "constraint_name", None)


async def list_rider_offers(
    session: AsyncSession,
    actor: AuthenticatedUser,
    rider_id: uuid.UUID,
) -> RiderOffersResponse:
    """Return active, unexpired PENDING offers for `rider_id` ordered earliest-expiring first.

    Strictly read-only: never mutates offers or orders during retrieval, and never exposes
    customer identifiers or sensitive personal information.
    """
    actor_id = _parse_actor_uuid(actor)
    _assert_rider_access(actor, actor_id, rider_id)

    db_role = (
        await session.execute(select(Actor.role).where(Actor.id == actor_id))
    ).scalar_one_or_none()
    if db_role != actor.role:
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    rider_exists = (
        await session.execute(select(Rider.id).where(Rider.id == rider_id))
    ).scalar_one_or_none()
    if rider_exists is None:
        raise NotFoundError("Rider not found", error_code="RIDER_NOT_FOUND")

    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    rows = (
        await session.execute(
            select(DispatchOffer, Order)
            .join(Order, Order.id == DispatchOffer.order_id)
            .where(
                DispatchOffer.rider_id == rider_id,
                DispatchOffer.status == DispatchOfferStatus.PENDING,
                DispatchOffer.expires_at > now,
                Order.status == OrderStatus.READY,
                Order.rider_id.is_(None),
            )
            .order_by(
                DispatchOffer.expires_at.asc(),
                DispatchOffer.created_at.asc(),
                DispatchOffer.id.asc(),
            )
        )
    ).all()

    offers = [
        RiderOfferItem(
            offer_id=str(offer.id),
            order_id=str(order.id),
            status=offer.status.value,
            attempt_number=offer.attempt_number,
            distance_km=offer.distance_km,
            created_at=offer.created_at.isoformat(),
            expires_at=offer.expires_at.isoformat(),
            restaurant_id=str(order.restaurant_id),
            pickup_location=OfferLocationPayload(lat=order.pickup_lat, lng=order.pickup_lng),
            delivery_location=OfferLocationPayload(lat=order.delivery_lat, lng=order.delivery_lng),
            order_total=format_decimal(order.total),
        )
        for offer, order in rows
    ]
    return RiderOffersResponse(offers=offers)


async def accept_rider_offer(
    session: AsyncSession,
    actor: AuthenticatedUser,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    *,
    redis_client: Redis | None = None,
) -> AcceptOfferResponse:
    """Atomically accept a dispatch offer and assign the order under strict lock ordering.

    Global lock order: `orders` -> `riders` -> `dispatch_offers`.
    PostgreSQL is authoritative; Redis availability does not affect correctness.

    Idempotency:
    - If the same rider retries acceptance of their own already-ACCEPTED offer for this
      assigned order, returns HTTP 200 with `idempotent_replay=True` without incrementing
      `active_order_count` or creating duplicate audit events.
    - If another rider already accepted the order, raises HTTP 409 (`ORDER_ALREADY_ASSIGNED`
      or `OFFER_NOT_PENDING`).
    """
    actor_id = _parse_actor_uuid(actor)
    _assert_rider_access(actor, actor_id, rider_id)
    offline_threshold = get_settings().rider_offline_threshold_seconds

    try:
        db_role = (
            await session.execute(select(Actor.role).where(Actor.id == actor_id))
        ).scalar_one_or_none()
        if db_role != actor.role:
            raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

        rider_exists = (
            await session.execute(select(Rider.id).where(Rider.id == rider_id))
        ).scalar_one_or_none()
        if rider_exists is None:
            raise NotFoundError("Rider not found", error_code="RIDER_NOT_FOUND")

        # Unlocked lookup to discover order_id without locking dispatch_offers before orders.
        offer_ref = (
            await session.execute(
                select(DispatchOffer.order_id, DispatchOffer.rider_id).where(
                    DispatchOffer.id == offer_id
                )
            )
        ).first()
        if offer_ref is None:
            raise NotFoundError("Offer not found", error_code="OFFER_NOT_FOUND")
        order_id, ref_rider_id = offer_ref
        if ref_rider_id != rider_id:
            raise ForbiddenError(
                "You do not own this dispatch offer",
                error_code="FORBIDDEN",
            )

        # Acquire locks in global order: orders -> riders -> dispatch_offers.
        order = (
            await session.execute(select(Order).where(Order.id == order_id).with_for_update())
        ).scalar_one_or_none()
        if order is None:
            raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")

        rider = (
            await session.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
        ).scalar_one_or_none()
        if rider is None:
            raise NotFoundError("Rider not found", error_code="RIDER_NOT_FOUND")

        offer = (
            await session.execute(
                select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
            )
        ).scalar_one_or_none()
        if offer is None:
            raise NotFoundError("Offer not found", error_code="OFFER_NOT_FOUND")
        if offer.rider_id != rider_id:
            raise ForbiddenError(
                "You do not own this dispatch offer",
                error_code="FORBIDDEN",
            )
        if offer.order_id != order.id:
            raise ConflictError("Offer order mismatch", error_code="OFFER_NOT_PENDING")

        # Safe idempotent replay checked BEFORE expiry/capacity so a retried successful
        # accept succeeds even after the 30s mark or once capacity reaches full.
        if offer.status == DispatchOfferStatus.ACCEPTED:
            if order.rider_id == rider_id:
                responded_ts = (offer.responded_at or offer.created_at).isoformat()
                replay = AcceptOfferResponse(
                    offer_id=str(offer.id),
                    order_id=str(order.id),
                    rider_id=str(rider.id),
                    offer_status=offer.status.value,
                    order_status=order.status.value,
                    responded_at=responded_ts,
                    active_order_count=rider.active_order_count,
                    capacity=rider.capacity,
                    idempotent_replay=True,
                )
                await session.rollback()
                return replay
            raise ConflictError(
                "Order is already assigned to another rider",
                error_code="ORDER_ALREADY_ASSIGNED",
            )

        if offer.status == DispatchOfferStatus.EXPIRED:
            raise ConflictError("Offer has expired", error_code="OFFER_EXPIRED")
        if offer.status != DispatchOfferStatus.PENDING:
            raise ConflictError(
                f"Offer is no longer pending (status: {offer.status.value})",
                error_code="OFFER_NOT_PENDING",
            )

        if order.status != OrderStatus.READY:
            raise ConflictError(
                f"Order is not ready for assignment (status: {order.status.value})",
                error_code="ORDER_NOT_READY",
            )
        if order.rider_id is not None:
            raise ConflictError(
                "Order is already assigned to another rider",
                error_code="ORDER_ALREADY_ASSIGNED",
            )

        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if offer.expires_at <= now:
            raise ConflictError("Offer has expired", error_code="OFFER_EXPIRED")

        if not rider.is_online:
            raise ConflictError("Rider is offline", error_code="RIDER_OFFLINE")
        if not is_rider_online(
            rider.last_seen_at,
            now=now,
            threshold_seconds=offline_threshold,
        ):
            raise ConflictError("Rider location is stale", error_code="RIDER_LOCATION_STALE")
        if rider.active_order_count >= rider.capacity:
            raise ConflictError("Rider capacity is full", error_code="RIDER_CAPACITY_FULL")

        # Apply atomic assignment, capacity increment, and competing-offer cancellation.
        order.rider_id = rider.id
        order.updated_at = now
        offer.status = DispatchOfferStatus.ACCEPTED
        offer.responded_at = now
        rider.active_order_count += 1
        rider.updated_at = now

        competing_offers = (
            await session.execute(
                select(DispatchOffer)
                .where(
                    DispatchOffer.order_id == order.id,
                    DispatchOffer.id != offer.id,
                    DispatchOffer.status == DispatchOfferStatus.PENDING,
                )
                .order_by(DispatchOffer.id.asc())
                .with_for_update()
            )
        ).scalars().all()
        for competing in competing_offers:
            competing.status = DispatchOfferStatus.CANCELLED
            competing.responded_at = now

        session.add(
            OrderEvent(
                order_id=order.id,
                actor_id=actor_id,
                actor_role=actor.role.value,
                from_status=order.status,
                to_status=order.status,
                event_type="dispatch.offer_accepted",
                event_metadata={
                    "offer_id": str(offer.id),
                    "rider_id": str(rider.id),
                    "attempt_number": offer.attempt_number,
                    "cancelled_competing_offers": len(competing_offers),
                },
            )
        )

        # Capture all response fields before commit to avoid async MissingGreenlet.
        response = AcceptOfferResponse(
            offer_id=str(offer.id),
            order_id=str(order.id),
            rider_id=str(rider.id),
            offer_status=offer.status.value,
            order_status=order.status.value,
            responded_at=now.isoformat(),
            active_order_count=rider.active_order_count,
            capacity=rider.capacity,
            idempotent_replay=False,
        )
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        sqlstate, constraint = _extract_pg_error_info(exc)
        if sqlstate == "23505" and constraint == "uq_offers_one_accepted_per_order":
            raise ConflictError(
                "Order is already assigned to another rider",
                error_code="ORDER_ALREADY_ASSIGNED",
            ) from None
        if sqlstate == "23514" and constraint == "ck_riders_active_order_count_lte_capacity":
            raise ConflictError(
                "Rider capacity is full",
                error_code="RIDER_CAPACITY_FULL",
            ) from None
        raise
    except Exception:
        await session.rollback()
        raise

    logger.info(
        "Dispatch offer accepted",
        extra={
            "order_id": str(order_id),
            "offer_id": str(offer_id),
            "rider_id": str(rider_id),
            "active_order_count": response.active_order_count,
            "capacity": response.capacity,
        },
    )
    # Publish tracking wake-up hint strictly AFTER commit; never fails a committed assignment.
    await publish_tracking_event(redis_client, order_id, "order.updated")
    return response
