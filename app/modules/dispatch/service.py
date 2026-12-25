"""Dispatch engine service: hybrid Redis fast path + PG-authoritative rider selection."""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, not_, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.config import Settings, get_settings
from app.db.models import (
    DispatchOffer,
    DispatchOfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    Rider,
)
from app.modules.riders.availability import is_rider_online
from app.redis_client.client import RedisUnavailableError
from app.redis_client.geo import find_nearby_riders
from app.redis_client.queue import enqueue_dispatch_job, schedule_dispatch_retry

logger = logging.getLogger(__name__)

# PRD §5.4 expanding search radii (km) and retry backoff parameters.
DISPATCH_SEARCH_RADII_KM: tuple[float, ...] = (3.0, 6.0, 10.0, 15.0)
DISPATCH_GEO_FAST_PATH_LIMIT = 50
DISPATCH_GEO_FAST_PATH_TIMEOUT_SECONDS = 0.5
# ~11m tolerance handles Redis 52-bit geohash quantization while catching real disagreements.
_COORD_MATCH_TOLERANCE_DEG = 1e-4
# Small bounding-box padding (~1.1m) prevents clipping exact boundary riders before Haversine.
_BBOX_PAD_DEG = 1e-5
# Mean IUGG Earth radius (km) used consistently across both SQL and Python Haversine.
EARTH_RADIUS_KM = 6371.0088

DISPATCH_RETRY_BASE_SECONDS = 5
DISPATCH_RETRY_MAX_SECONDS = 15
DISPATCH_CYCLE_COOLDOWN_SECONDS = 60

_OFFER_UNIQUE_CONSTRAINTS = frozenset(
    {
        "uq_offers_one_pending_per_order",
        "uq_offers_one_accepted_per_order",
    }
)


def _is_offer_uniqueness_conflict(exc: IntegrityError) -> bool:
    """Return True only for PostgreSQL partial unique violations on dispatch_offers."""
    orig = exc.orig
    if orig is None:
        return False
    cause = getattr(orig, "__cause__", None) or orig
    return (
        getattr(cause, "sqlstate", None) == "23505"
        and getattr(cause, "constraint_name", None) in _OFFER_UNIQUE_CONSTRAINTS
    )


def _compute_retry_delay_seconds(attempt_count: int) -> int:
    """Bounded retry backoff (5s -> 10s -> 15s cap) to prevent busy loops."""
    step = max(1, attempt_count + 1)
    return min(DISPATCH_RETRY_BASE_SECONDS * step, DISPATCH_RETRY_MAX_SECONDS)


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Exact great-circle distance (km) with safe [0, 1] clamping before sqrt/asin."""
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    r_lat1 = math.radians(lat1)
    r_lat2 = math.radians(lat2)
    sin_dlat = math.sin(dlat / 2.0)
    sin_dlng = math.sin(dlng / 2.0)
    a_raw = (sin_dlat * sin_dlat) + (math.cos(r_lat1) * math.cos(r_lat2) * sin_dlng * sin_dlng)
    a_clamped = min(1.0, max(0.0, a_raw))
    return 2.0 * EARTH_RADIUS_KM * math.asin(math.sqrt(a_clamped))


def _haversine_km_expr(pickup_lat: float, pickup_lng: float) -> ColumnElement[float]:
    """SQLAlchemy expression mirroring `haversine_km` with safe [0, 1] clamping."""
    dlat = func.radians(Rider.last_lat - pickup_lat)
    dlng = func.radians(Rider.last_lng - pickup_lng)
    lat1_rad = math.radians(pickup_lat)
    lat2_rad = func.radians(Rider.last_lat)
    sin_dlat = func.sin(dlat / 2.0)
    sin_dlng = func.sin(dlng / 2.0)
    a_raw = (sin_dlat * sin_dlat) + (math.cos(lat1_rad) * func.cos(lat2_rad) * sin_dlng * sin_dlng)
    a_clamped = func.least(1.0, func.greatest(0.0, a_raw))
    return 2.0 * EARTH_RADIUS_KM * func.asin(func.sqrt(a_clamped))


def _bounding_box_conditions(
    pickup_lat: float,
    pickup_lng: float,
    radius_km: float,
) -> list[ColumnElement[bool]]:
    """Safe lat/lng bounding-box predicates handling high latitudes and ±180° wraparound."""
    delta_lat = math.degrees(radius_km / EARTH_RADIUS_KM) + _BBOX_PAD_DEG
    min_lat = max(-90.0, pickup_lat - delta_lat)
    max_lat = min(90.0, pickup_lat + delta_lat)
    conditions: list[ColumnElement[bool]] = [Rider.last_lat.between(min_lat, max_lat)]

    # If the circle reaches either pole or cosine approaches zero, skip longitude bounds.
    if min_lat <= -90.0 or max_lat >= 90.0:
        return conditions
    cos_ref = min(math.cos(math.radians(min_lat)), math.cos(math.radians(max_lat)))
    if cos_ref <= 1e-6:
        return conditions

    delta_lng = math.degrees(radius_km / (EARTH_RADIUS_KM * cos_ref)) + _BBOX_PAD_DEG
    if delta_lng >= 180.0:
        return conditions

    raw_min_lng = pickup_lng - delta_lng
    raw_max_lng = pickup_lng + delta_lng
    if raw_min_lng < -180.0:
        conditions.append(
            or_(Rider.last_lng >= raw_min_lng + 360.0, Rider.last_lng <= raw_max_lng)
        )
    elif raw_max_lng > 180.0:
        conditions.append(
            or_(Rider.last_lng >= raw_min_lng, Rider.last_lng <= raw_max_lng - 360.0)
        )
    else:
        conditions.append(Rider.last_lng.between(raw_min_lng, raw_max_lng))
    return conditions


def _coords_match_redis(
    pg_lat: float,
    pg_lng: float,
    redis_lat: float,
    redis_lng: float,
) -> bool:
    """Return True iff PostgreSQL and Redis coordinates agree within geohash quantization."""
    if abs(pg_lat - redis_lat) > _COORD_MATCH_TOLERANCE_DEG:
        return False
    dlng = abs(pg_lng - redis_lng)
    if dlng > 180.0:
        dlng = 360.0 - dlng
    return dlng <= _COORD_MATCH_TOLERANCE_DEG


async def _find_nearest_eligible_in_pg(
    session: AsyncSession,
    pickup_lat: float,
    pickup_lng: float,
    radius_km: float,
    *,
    excluded_rider_ids: set[uuid.UUID],
    now: datetime,
    offline_threshold_seconds: int,
    strictly_better_than: tuple[float, uuid.UUID] | None = None,
) -> tuple[uuid.UUID, float] | None:
    """Authoritative PostgreSQL nearest-eligible rider query (returns at most 1 row).

    When `strictly_better_than=(dist_km, rider_id)` is supplied by the Redis fast path,
    narrows the bounding box to `min(radius_km, dist_km)` and returns a row only if
    PostgreSQL knows a strictly nearer (or equal-distance lower-UUID) eligible rider.
    """
    cutoff = now - timedelta(seconds=offline_threshold_seconds)
    search_radius = (
        min(radius_km, strictly_better_than[0])
        if strictly_better_than is not None
        else radius_km
    )
    distance_expr = _haversine_km_expr(pickup_lat, pickup_lng)

    conditions: list[ColumnElement[bool]] = [
        Rider.is_online.is_(True),
        Rider.last_seen_at.is_not(None),
        Rider.last_seen_at >= cutoff,
        Rider.active_order_count < Rider.capacity,
        Rider.last_lat.is_not(None),
        Rider.last_lng.is_not(None),
        *_bounding_box_conditions(pickup_lat, pickup_lng, search_radius),
        distance_expr <= radius_km,
    ]
    if excluded_rider_ids:
        conditions.append(Rider.id.notin_(excluded_rider_ids))
    if strictly_better_than is not None:
        hint_dist, _hint_id = strictly_better_than
        # Include 1 micrometer padding (1e-9 km) so Python-vs-PostgreSQL libm rounding
        # can never drop a colocated or tied rider; PostgreSQL orders deterministically.
        conditions.append(distance_expr <= hint_dist + 1e-9)

    stmt = (
        select(Rider.id, distance_expr.label("distance_km"))
        .where(*conditions)
        .order_by(distance_expr.asc(), Rider.id.asc())
        .limit(1)
    )
    row = (await session.execute(stmt)).first()
    if row is None:
        return None
    return row[0], float(row[1])


async def _probe_redis_fast_path(
    session: AsyncSession,
    redis_client: Redis,
    pickup_lat: float,
    pickup_lng: float,
    radius_km: float,
    *,
    excluded_rider_ids: set[uuid.UUID],
    now: datetime,
    offline_threshold_seconds: int,
) -> tuple[uuid.UUID, float] | None:
    """Use Redis GEO solely as a fast hint; PostgreSQL always proves final eligibility & rank.

    Returns a verified `(rider_id, pg_distance_km)` iff Redis returns a candidate whose
    PostgreSQL record is eligible, coordinates agree within tolerance, and no strictly
    closer eligible rider exists in PostgreSQL. Otherwise returns None (caller runs the
    full authoritative PostgreSQL query for `radius_km`).
    """
    try:
        nearby = await asyncio.wait_for(
            find_nearby_riders(
                redis_client,
                pickup_lat,
                pickup_lng,
                radius_km,
                limit=DISPATCH_GEO_FAST_PATH_LIMIT,
            ),
            timeout=DISPATCH_GEO_FAST_PATH_TIMEOUT_SECONDS,
        )
    except (RedisUnavailableError, RedisError, OSError, TimeoutError) as exc:
        logger.warning(
            "Redis GEO fast path unavailable; falling back to PostgreSQL",
            extra={"radius_km": radius_km, "error_type": type(exc).__name__},
        )
        return None

    if not nearby:
        return None

    candidate_by_id: dict[uuid.UUID, tuple[float, float]] = {}
    ordered_ids: list[uuid.UUID] = []
    for entry in nearby:
        try:
            rid = uuid.UUID(entry.rider_id)
        except ValueError:
            continue
        if rid in excluded_rider_ids or rid in candidate_by_id:
            continue
        candidate_by_id[rid] = (entry.lat, entry.lng)
        ordered_ids.append(rid)

    if not ordered_ids:
        return None

    db_riders = (
        await session.execute(select(Rider).where(Rider.id.in_(ordered_ids)))
    ).scalars().all()
    riders_by_id = {rider.id: rider for rider in db_riders}

    best_hint: tuple[float, uuid.UUID] | None = None
    for rid in ordered_ids:
        rider = riders_by_id.get(rid)
        if (
            rider is None
            or not rider.is_online
            or not is_rider_online(
                rider.last_seen_at,
                now=now,
                threshold_seconds=offline_threshold_seconds,
            )
            or rider.active_order_count >= rider.capacity
            or rider.last_lat is None
            or rider.last_lng is None
        ):
            continue

        redis_lat, redis_lng = candidate_by_id[rid]
        if not _coords_match_redis(rider.last_lat, rider.last_lng, redis_lat, redis_lng):
            # Disagreement detected: defer immediately to authoritative PostgreSQL query.
            return None

        pg_dist = haversine_km(pickup_lat, pickup_lng, rider.last_lat, rider.last_lng)
        if pg_dist > radius_km:
            continue
        # Track the best verified hint across this Redis batch (nearest PG dist, then UUID).
        if best_hint is None or (pg_dist, rid) < best_hint:
            best_hint = (pg_dist, rid)

    if best_hint is None:
        return None

    # Confirm in PostgreSQL (narrowed to min(radius_km, hint_dist)) that no closer or
    # lower-UUID tied eligible rider exists outside the Redis hint.
    winner = await _find_nearest_eligible_in_pg(
        session,
        pickup_lat,
        pickup_lng,
        radius_km,
        excluded_rider_ids=excluded_rider_ids,
        now=now,
        offline_threshold_seconds=offline_threshold_seconds,
        strictly_better_than=best_hint,
    )
    if winner is not None:
        return winner
    return best_hint[1], best_hint[0]


async def _find_candidate_in_radius(
    session: AsyncSession,
    redis_client: Redis,
    pickup_lat: float,
    pickup_lng: float,
    radius_km: float,
    *,
    excluded_rider_ids: set[uuid.UUID],
    now: datetime,
    offline_threshold_seconds: int,
    use_redis_fast_path: bool,
) -> tuple[uuid.UUID, float] | None:
    """Find the exact nearest eligible rider within `radius_km` (PG-authoritative)."""
    if use_redis_fast_path:
        hint = await _probe_redis_fast_path(
            session,
            redis_client,
            pickup_lat,
            pickup_lng,
            radius_km,
            excluded_rider_ids=excluded_rider_ids,
            now=now,
            offline_threshold_seconds=offline_threshold_seconds,
        )
        if hint is not None:
            return hint

    return await _find_nearest_eligible_in_pg(
        session,
        pickup_lat,
        pickup_lng,
        radius_km,
        excluded_rider_ids=excluded_rider_ids,
        now=now,
        offline_threshold_seconds=offline_threshold_seconds,
    )


async def _schedule_retry_safely(
    redis_client: Redis,
    order_id: uuid.UUID,
    delay_seconds: int,
    now_ts: float,
) -> None:
    try:
        await schedule_dispatch_retry(
            redis_client,
            order_id,
            delay_seconds=delay_seconds,
            now=now_ts,
        )
    except Exception as exc:
        # Reconciler recovers unfinished READY orders from PostgreSQL if Redis is down.
        logger.error(
            "Failed to schedule dispatch retry in Redis",
            extra={"order_id": str(order_id), "error_type": type(exc).__name__},
        )


async def _try_lock_and_create_offer(
    session: AsyncSession,
    redis_client: Redis,
    locked_order: Order,
    prior_offers: list[DispatchOffer],
    *,
    base_excluded_ids: set[uuid.UUID],
    race_excluded_ids: set[uuid.UUID],
    now: datetime,
    offline_threshold_seconds: int,
    offer_timeout_seconds: int,
) -> DispatchOffer | None:
    """Sweep radii in order, lock chosen rider, re-verify eligibility, and insert offer."""
    local_excluded = base_excluded_ids | race_excluded_ids

    for radius_km in DISPATCH_SEARCH_RADII_KM:
        use_fast_path = True
        while True:
            candidate = await _find_candidate_in_radius(
                session,
                redis_client,
                locked_order.pickup_lat,
                locked_order.pickup_lng,
                radius_km,
                excluded_rider_ids=local_excluded,
                now=now,
                offline_threshold_seconds=offline_threshold_seconds,
                use_redis_fast_path=use_fast_path,
            )
            use_fast_path = False
            if candidate is None:
                break

            candidate_id, _selected_distance_km = candidate

            # Lock order preserved: `orders` is already locked -> lock `riders` next.
            locked_rider = (
                await session.execute(
                    select(Rider).where(Rider.id == candidate_id).with_for_update()
                )
            ).scalar_one_or_none()
            if (
                locked_rider is None
                or not locked_rider.is_online
                or not is_rider_online(
                    locked_rider.last_seen_at,
                    now=now,
                    threshold_seconds=offline_threshold_seconds,
                )
                or locked_rider.active_order_count >= locked_rider.capacity
                or locked_rider.last_lat is None
                or locked_rider.last_lng is None
            ):
                race_excluded_ids.add(candidate_id)
                local_excluded.add(candidate_id)
                continue

            locked_distance_km = haversine_km(
                locked_order.pickup_lat,
                locked_order.pickup_lng,
                locked_rider.last_lat,
                locked_rider.last_lng,
            )
            if locked_distance_km > radius_km:
                race_excluded_ids.add(candidate_id)
                local_excluded.add(candidate_id)
                continue

            # Create offer only after both `orders` and `riders` locks are held.
            attempt_number = (
                max((offer.attempt_number for offer in prior_offers), default=0) + 1
            )
            expires_at = now + timedelta(seconds=offer_timeout_seconds)

            offer = DispatchOffer(
                id=uuid.uuid4(),
                order_id=locked_order.id,
                rider_id=locked_rider.id,
                status=DispatchOfferStatus.PENDING,
                distance_km=locked_distance_km,
                attempt_number=attempt_number,
                created_at=now,
                expires_at=expires_at,
                responded_at=None,
            )
            session.add(offer)
            session.add(
                OrderEvent(
                    order_id=locked_order.id,
                    actor_id=None,
                    actor_role="system",
                    from_status=locked_order.status,
                    to_status=locked_order.status,
                    event_type="dispatch.offer_created",
                    event_metadata={
                        "offer_id": str(offer.id),
                        "rider_id": str(locked_rider.id),
                        "distance_km": round(locked_distance_km, 4),
                        "attempt_number": attempt_number,
                        "expires_at": expires_at.isoformat(),
                    },
                )
            )
            return offer

    return None


async def dispatch_order(
    session: AsyncSession,
    redis_client: Redis,
    order_id: uuid.UUID,
    *,
    now: datetime | None = None,
    settings: Settings | None = None,
) -> DispatchOffer | None:
    """Create at most one PENDING DispatchOffer for a READY unassigned order.

    Invariants enforced:
    - Never assigns `orders.rider_id` and never increments `riders.active_order_count`.
    - Global lock ordering: `orders` -> `riders` -> `dispatch_offers`.
    - PostgreSQL is authoritative for order status, rider eligibility, capacity, coordinates,
      distance ordering, and offer uniqueness.
    - Redis GEO acts strictly as a fast lookup; failures or disagreements fall back to PG.
    - Duplicate queue jobs are safe no-ops.
    """
    cfg = settings or get_settings()
    current_time = datetime.now(tz=UTC) if now is None else now
    offline_threshold = cfg.rider_offline_threshold_seconds
    offer_timeout = cfg.dispatch_offer_timeout_seconds

    try:
        # 1. Lock the order row first (`orders` -> `riders` -> `dispatch_offers`).
        locked_order = (
            await session.execute(select(Order).where(Order.id == order_id).with_for_update())
        ).scalar_one_or_none()
        if (
            locked_order is None
            or locked_order.status != OrderStatus.READY
            or locked_order.rider_id is not None
        ):
            await session.rollback()
            return None

        # 2. Check existing offers under the order lock (no FOR UPDATE on dispatch_offers yet).
        prior_offers = list(
            (
                await session.execute(
                    select(DispatchOffer)
                    .where(DispatchOffer.order_id == order_id)
                    .order_by(DispatchOffer.attempt_number.asc())
                )
            ).scalars().all()
        )
        if any(
            offer.status in (DispatchOfferStatus.PENDING, DispatchOfferStatus.ACCEPTED)
            for offer in prior_offers
        ):
            await session.rollback()
            return None

        prior_rider_ids = {offer.rider_id for offer in prior_offers}
        race_excluded_ids: set[uuid.UUID] = set()

        # 3. Primary sweep excluding riders already tried in this cycle.
        offer = await _try_lock_and_create_offer(
            session,
            redis_client,
            locked_order,
            prior_offers,
            base_excluded_ids=prior_rider_ids,
            race_excluded_ids=race_excluded_ids,
            now=current_time,
            offline_threshold_seconds=offline_threshold,
            offer_timeout_seconds=offer_timeout,
        )

        # 4. After 60s cooldown with no fresh rider, allow re-offering previously tried riders
        #    (while still skipping any rider that just failed lock re-verification).
        if offer is None and prior_offers:
            latest_offer_time = max(
                (item.responded_at or item.created_at) for item in prior_offers
            )
            if (
                current_time - latest_offer_time
            ).total_seconds() >= DISPATCH_CYCLE_COOLDOWN_SECONDS:
                offer = await _try_lock_and_create_offer(
                    session,
                    redis_client,
                    locked_order,
                    prior_offers,
                    base_excluded_ids=set(),
                    race_excluded_ids=race_excluded_ids,
                    now=current_time,
                    offline_threshold_seconds=offline_threshold,
                    offer_timeout_seconds=offer_timeout,
                )

        if offer is None:
            await session.rollback()
            delay = _compute_retry_delay_seconds(len(prior_offers))
            await _schedule_retry_safely(redis_client, order_id, delay, current_time.timestamp())
            logger.info(
                "No eligible rider found; scheduled retry",
                extra={
                    "order_id": str(order_id),
                    "prior_attempts": len(prior_offers),
                    "retry_delay_seconds": delay,
                },
            )
            return None

        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if _is_offer_uniqueness_conflict(exc):
            return None
        raise
    except Exception:
        await session.rollback()
        raise

    logger.info(
        "Dispatch offer created",
        extra={
            "order_id": str(order_id),
            "offer_id": str(offer.id),
            "rider_id": str(offer.rider_id),
            "attempt_number": offer.attempt_number,
        },
    )
    return offer


async def expire_overdue_offers(
    session: AsyncSession,
    redis_client: Redis,
    *,
    now: datetime | None = None,
    batch_size: int = 100,
) -> int:
    """Expire overdue PENDING offers safely and enqueue retries for unassigned READY orders.

    Locks rows per offer in global order (`orders` -> `dispatch_offers`) so concurrent
    acceptance or cancellation cannot deadlock.
    """
    current_time = datetime.now(tz=UTC) if now is None else now
    overdue = (
        await session.execute(
            select(DispatchOffer.id, DispatchOffer.order_id)
            .where(
                DispatchOffer.status == DispatchOfferStatus.PENDING,
                DispatchOffer.expires_at <= current_time,
            )
            .order_by(DispatchOffer.expires_at.asc())
            .limit(batch_size)
        )
    ).all()

    if not overdue:
        return 0

    expired_count = 0
    retry_order_ids: list[uuid.UUID] = []

    for offer_id, order_id in overdue:
        try:
            order = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            offer = (
                await session.execute(
                    select(DispatchOffer)
                    .where(
                        DispatchOffer.id == offer_id,
                        DispatchOffer.status == DispatchOfferStatus.PENDING,
                        DispatchOffer.expires_at <= current_time,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if offer is None:
                await session.rollback()
                continue

            offer.status = DispatchOfferStatus.EXPIRED
            offer.responded_at = current_time
            if order is not None:
                session.add(
                    OrderEvent(
                        order_id=order.id,
                        actor_id=None,
                        actor_role="system",
                        from_status=order.status,
                        to_status=order.status,
                        event_type="dispatch.offer_expired",
                        event_metadata={
                            "offer_id": str(offer.id),
                            "rider_id": str(offer.rider_id),
                            "attempt_number": offer.attempt_number,
                        },
                    )
                )
            should_retry = (
                order is not None
                and order.status == OrderStatus.READY
                and order.rider_id is None
            )
            await session.commit()
            expired_count += 1
            if should_retry:
                retry_order_ids.append(order_id)
        except Exception:
            await session.rollback()
            raise

    for retry_order_id in retry_order_ids:
        try:
            await enqueue_dispatch_job(redis_client, retry_order_id)
        except Exception as exc:
            logger.error(
                "Failed to enqueue retry after offer expiry",
                extra={"order_id": str(retry_order_id), "error_type": type(exc).__name__},
            )

    if expired_count:
        logger.info("Expired overdue dispatch offers", extra={"expired_count": expired_count})
    return expired_count


async def reconcile_ready_orders(
    session: AsyncSession,
    redis_client: Redis,
    *,
    now: datetime | None = None,
    batch_size: int = 100,
    min_retry_gap_seconds: int = DISPATCH_RETRY_BASE_SECONDS,
) -> int:
    """Recover READY unassigned orders lacking any PENDING/ACCEPTED offer from PostgreSQL.

    Uses `only_if_absent=True` (`ZADD ... NX`) so an existing backoff deadline in Redis
    is never flattened back to zero, while wiped/lost jobs are recovered immediately.
    """
    current_time = datetime.now(tz=UTC) if now is None else now
    live_offer_exists = (
        select(DispatchOffer.id)
        .where(
            DispatchOffer.order_id == Order.id,
            DispatchOffer.status.in_((DispatchOfferStatus.PENDING, DispatchOfferStatus.ACCEPTED)),
        )
        .exists()
    )
    order_ids = (
        await session.execute(
            select(Order.id)
            .where(
                Order.status == OrderStatus.READY,
                Order.rider_id.is_(None),
                not_(live_offer_exists),
            )
            .order_by(Order.ready_at.asc().nullslast(), Order.created_at.asc())
            .limit(batch_size)
        )
    ).scalars().all()

    to_reconcile: list[uuid.UUID] = []
    for order_id in order_ids:
        last_activity = (
            await session.execute(
                select(
                    func.max(func.coalesce(DispatchOffer.responded_at, DispatchOffer.created_at))
                ).where(DispatchOffer.order_id == order_id)
            )
        ).scalar_one()
        if (
            last_activity is not None
            and (current_time - last_activity).total_seconds() < min_retry_gap_seconds
        ):
            continue
        to_reconcile.append(order_id)

    await session.rollback()
    for order_id in to_reconcile:
        await schedule_dispatch_retry(
            redis_client,
            order_id,
            delay_seconds=0,
            now=current_time.timestamp(),
            only_if_absent=True,
        )

    reconciled = len(to_reconcile)
    if reconciled:
        logger.info("Reconciled READY orders for dispatch", extra={"reconciled_count": reconciled})
    return reconciled
