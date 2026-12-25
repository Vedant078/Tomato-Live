"""Service logic for flag-gated evaluation actor seeding across PostgreSQL and Redis."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import UserRole, create_access_token
from app.db.models import Actor, Restaurant, Rider
from app.modules.eval.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalCustomerResponse,
    EvalRestaurantResponse,
    EvalRiderResponse,
)
from app.redis_client.geo import (
    remove_rider_location,
    update_rider_location,
    validate_coordinates,
)

logger = logging.getLogger(__name__)

# ~0.001 degrees ≈ 111 m per ring step around `near` (well within typical dispatch radii).
_OFFSET_STEP_DEGREES = 0.001
_OFFSET_DIRECTIONS: tuple[tuple[int, int], ...] = ((1, 0), (-1, 0), (0, 1), (0, -1))


def compute_restaurant_coordinates(
    base_lat: float,
    base_lng: float,
    index: int,
) -> tuple[float, float]:
    """Compute deterministic small offsets around `(base_lat, base_lng)` within GEO bounds."""
    base_lat, base_lng = validate_coordinates(base_lat, base_lng)
    if index == 0:
        return base_lat, base_lng

    step = ((index - 1) // len(_OFFSET_DIRECTIONS)) + 1
    lat_sign, lng_sign = _OFFSET_DIRECTIONS[(index - 1) % len(_OFFSET_DIRECTIONS)]
    delta = _OFFSET_STEP_DEGREES * step

    candidate_lat = base_lat + (lat_sign * delta)
    candidate_lng = base_lng + (lng_sign * delta)

    try:
        return validate_coordinates(candidate_lat, candidate_lng)
    except ValueError:
        # Flip direction if `near` sits directly on a latitude/longitude boundary.
        return validate_coordinates(base_lat - (lat_sign * delta), base_lng - (lng_sign * delta))


async def _cleanup_seeded_riders(redis_client: Redis, rider_ids: list[uuid.UUID]) -> None:
    """Best-effort compensating removal of riders written to Redis before a failure."""
    for rider_id in rider_ids:
        try:
            await remove_rider_location(redis_client, rider_id)
        except Exception as exc:
            logger.error(
                "Compensating Redis cleanup failed for seeded rider",
                extra={"rider_id": str(rider_id), "error_type": type(exc).__name__},
            )


async def seed_eval_actors(
    session: AsyncSession,
    redis_client: Redis,
    payload: EvalActorsRequest,
) -> EvalActorsResponse:
    """Create evaluation actors in PostgreSQL and pre-seed riders in Redis GEO.

    Consistency strategy & limitation (PostgreSQL and Redis do not share one atomic
    transaction, so cross-system cleanup is best-effort rather than fully atomic):
    1. Generate all UUIDs upfront, insert all PostgreSQL rows, and flush.
    2. Mint JWT tokens while the DB transaction is still uncommitted.
    3. Seed each rider in Redis GEO + last_seen at the exact DB coordinates and timestamp.
    4. Commit PostgreSQL.
    5. On any failure after Redis writes begin (including ambiguous Redis errors where a
       write may have succeeded before the response was lost, or DB commit failures),
       attempt PostgreSQL rollback and always attempt compensating Redis removal for
       ALL generated rider IDs — even if rollback itself fails — then re-raise the
       original exception.
    """
    base_lat, base_lng = validate_coordinates(payload.near.lat, payload.near.lng)
    now = datetime.now(tz=UTC)

    customer_actors = [
        Actor(id=uuid.uuid4(), role=UserRole.CUSTOMER, name=f"Eval Customer {i + 1}")
        for i in range(payload.customers)
    ]
    restaurant_actors = [
        Actor(id=uuid.uuid4(), role=UserRole.RESTAURANT, name=f"Eval Restaurant {i + 1}")
        for i in range(payload.restaurants)
    ]
    rider_actors = [
        Actor(id=uuid.uuid4(), role=UserRole.RIDER, name=f"Eval Rider {i + 1}")
        for i in range(payload.riders)
    ]

    restaurants: list[Restaurant] = []
    for i, actor in enumerate(restaurant_actors):
        rest_lat, rest_lng = compute_restaurant_coordinates(base_lat, base_lng, i)
        restaurants.append(
            Restaurant(
                id=actor.id,
                name=actor.name or f"Eval Restaurant {i + 1}",
                lat=rest_lat,
                lng=rest_lng,
            )
        )

    riders = [
        Rider(
            id=actor.id,
            capacity=payload.rider_capacity,
            active_order_count=0,
            is_online=True,
            last_lat=base_lat,
            last_lng=base_lng,
            last_seen_at=now,
        )
        for actor in rider_actors
    ]

    all_rider_ids = [rider.id for rider in riders]
    redis_write_started = False
    try:
        session.add_all(customer_actors)
        session.add_all(restaurant_actors)
        session.add_all(rider_actors)
        await session.flush()

        session.add_all(restaurants)
        session.add_all(riders)
        await session.flush()

        response = EvalActorsResponse(
            riders=[
                EvalRiderResponse(
                    id=str(rider.id),
                    token=create_access_token(str(rider.id), UserRole.RIDER),
                    capacity=rider.capacity,
                )
                for rider in riders
            ],
            restaurants=[
                EvalRestaurantResponse(
                    id=str(restaurant.id),
                    token=create_access_token(str(restaurant.id), UserRole.RESTAURANT),
                )
                for restaurant in restaurants
            ],
            customers=[
                EvalCustomerResponse(
                    id=str(customer.id),
                    token=create_access_token(str(customer.id), UserRole.CUSTOMER),
                )
                for customer in customer_actors
            ],
        )

        # Treat every generated rider ID as a potential Redis write once seeding begins:
        # a failed client call can still have applied its write on the Redis server.
        redis_write_started = True
        for rider in riders:
            await update_rider_location(
                redis_client,
                rider.id,
                base_lat,
                base_lng,
                timestamp=now,
            )

        await session.commit()
    except Exception:
        try:
            await session.rollback()
        except Exception as rollback_exc:
            logger.error(
                "Database rollback failed while aborting eval actor seeding",
                extra={"error_type": type(rollback_exc).__name__},
            )
        finally:
            if redis_write_started and all_rider_ids:
                await _cleanup_seeded_riders(redis_client, all_rider_ids)
        raise

    logger.info(
        "Seeded evaluation actors",
        extra={
            "riders_count": len(riders),
            "restaurants_count": len(restaurants),
            "customers_count": len(customer_actors),
            "rider_capacity": payload.rider_capacity,
        },
    )
    return response
