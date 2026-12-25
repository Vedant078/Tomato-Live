"""Rider location heartbeat service coordinating PostgreSQL and Redis GEO updates."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.exceptions import ForbiddenError, NotFoundError, UnauthorizedError
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import Actor, Rider
from app.modules.riders.schemas import RiderLocationResponse, RiderLocationUpdateRequest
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
