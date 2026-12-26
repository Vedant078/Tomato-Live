"""SSE live order tracking: Redis Pub/Sub notifications + authoritative PG snapshots."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime
from typing import Any

from fastapi import Request
from redis.asyncio import Redis
from redis.asyncio.client import PubSub
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import get_settings
from app.core.exceptions import ForbiddenError, NotFoundError, UnauthorizedError
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import Actor, Order, OrderEvent, OrderStatus, Rider

logger = logging.getLogger(__name__)

TERMINAL_TRACKING_STATUSES = frozenset({OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value})
_VALID_NOTIFICATION_TYPES = frozenset({"order.updated", "rider.location"})
_ACTIVE_TRACKING_ORDER_STATUSES = (OrderStatus.READY, OrderStatus.PICKED_UP)
_MAX_RESUBSCRIBE_BACKOFF_SECONDS = 30.0
_MAX_DISCONNECT_POLL_SECONDS = 1.0


def tracking_channel(order_id: uuid.UUID | str) -> str:
    """Return the Redis Pub/Sub channel name for an order's tracking notifications."""
    return f"tomato:orders:{order_id}:tracking"


def format_sse_event(
    event: str,
    data: dict[str, Any],
    *,
    event_id: str | None = None,
) -> str:
    """Format a single SSE frame using exact spec newline delimiters."""
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data, separators=(',', ':'))}")
    return "\n".join(lines) + "\n\n"


def try_resolve_redis_client(
    request: Request,
    dependency: Callable[[], Redis],
) -> Redis | None:
    """Resolve the Redis client without turning a Redis outage into an HTTP failure."""
    provider = request.app.dependency_overrides.get(dependency, dependency)
    try:
        return provider()
    except Exception as exc:
        logger.warning(
            "Redis client unavailable for tracking notification",
            extra={"error_type": type(exc).__name__},
        )
        return None


async def publish_tracking_event(
    redis_client: Redis | None,
    order_id: uuid.UUID | str,
    event_type: str,
) -> bool:
    """Best-effort post-commit Pub/Sub notification (never raises, never authoritative)."""
    if redis_client is None:
        return False
    if event_type not in _VALID_NOTIFICATION_TYPES:
        raise ValueError(f"Unsupported tracking event_type: {event_type}")

    channel = tracking_channel(order_id)
    payload = json.dumps(
        {
            "order_id": str(order_id),
            "event_type": event_type,
            "published_at": datetime.now(tz=UTC).isoformat(),
        },
        separators=(",", ":"),
    )
    try:
        await redis_client.publish(channel, payload)
        return True
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning(
            "Failed to publish tracking notification to Redis",
            extra={
                "order_id": str(order_id),
                "event_type": event_type,
                "error_type": type(exc).__name__,
            },
        )
        return False


async def publish_active_orders_location(
    session: AsyncSession,
    redis_client: Redis | None,
    rider_id: uuid.UUID,
) -> int:
    """Publish `rider.location` notifications for all active orders assigned to `rider_id`."""
    if redis_client is None:
        return 0
    try:
        order_ids = (
            await session.execute(
                select(Order.id).where(
                    Order.rider_id == rider_id,
                    Order.status.in_(_ACTIVE_TRACKING_ORDER_STATUSES),
                )
            )
        ).scalars().all()
        await session.rollback()
    except Exception as exc:
        logger.warning(
            "Failed to query active orders for rider tracking notification",
            extra={"rider_id": str(rider_id), "error_type": type(exc).__name__},
        )
        return 0

    published = 0
    for oid in order_ids:
        if await publish_tracking_event(redis_client, oid, "rider.location"):
            published += 1
    return published


def _iso_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def assert_tracking_access(
    order: Order,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> None:
    """Enforce exact M3 order-visibility rules (no unassigned riders, no cross-user leakage)."""
    if actor.role == UserRole.ADMIN:
        return
    if actor.role == UserRole.CUSTOMER and order.customer_id == actor_id:
        return
    if actor.role == UserRole.RESTAURANT and order.restaurant_id == actor_id:
        return
    if actor.role == UserRole.RIDER and order.rider_id is not None and order.rider_id == actor_id:
        return
    raise ForbiddenError(
        "You do not have permission to track this order",
        error_code="FORBIDDEN",
    )


def _snapshot_signature(snapshot: dict[str, Any]) -> str:
    """Canonical fingerprint of authoritative business state for deduplication."""
    return json.dumps(snapshot, sort_keys=True, separators=(",", ":"))


def _classify_change(
    previous: dict[str, Any] | None,
    current: dict[str, Any],
    hint_event: str | None,
) -> str:
    """Choose `order.updated` vs `rider.location` strictly from actual snapshot differences."""
    if previous is None:
        return "snapshot"
    order_changed = (
        previous["status"] != current["status"]
        or previous["payment_status"] != current["payment_status"]
        or previous["eta_seconds"] != current["eta_seconds"]
        or previous["delay_reason"] != current["delay_reason"]
        or previous["cancel_reason"] != current["cancel_reason"]
        or previous["timestamps"] != current["timestamps"]
        or (previous["rider"] or {}).get("id") != (current["rider"] or {}).get("id")
    )
    if order_changed:
        return "order.updated"
    if previous["rider"] != current["rider"]:
        return "rider.location"
    if hint_event in _VALID_NOTIFICATION_TYPES:
        return hint_event
    return "order.updated"


async def build_tracking_snapshot(
    session: AsyncSession,
    order_id: uuid.UUID,
    *,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
    verify_actor_role: bool = False,
) -> dict[str, Any]:
    """Read an authoritative, PII-minimized tracking snapshot directly from PostgreSQL.

    Never invents ETA values, coordinates, statuses, or timestamps.
    """
    if verify_actor_role:
        db_role = (
            await session.execute(select(Actor.role).where(Actor.id == actor_id))
        ).scalar_one_or_none()
        if db_role != actor.role:
            raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    order = (
        await session.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")
    assert_tracking_access(order, actor, actor_id)

    rider_payload: dict[str, Any] | None = None
    if order.rider_id is not None:
        rider = (
            await session.execute(
                select(
                    Rider.id,
                    Rider.is_online,
                    Rider.last_lat,
                    Rider.last_lng,
                    Rider.last_seen_at,
                ).where(Rider.id == order.rider_id)
            )
        ).first()
        if rider is not None:
            r_id, r_online, r_lat, r_lng, r_seen = rider
            location = (
                {"lat": r_lat, "lng": r_lng}
                if r_lat is not None and r_lng is not None
                else None
            )
            rider_payload = {
                "id": str(r_id),
                "is_online": bool(r_online),
                "location": location,
                "last_seen_at": _iso_or_none(r_seen),
            }

    last_event_id = (
        await session.execute(
            select(func.max(OrderEvent.id)).where(OrderEvent.order_id == order.id)
        )
    ).scalar_one()

    return {
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "restaurant_id": str(order.restaurant_id),
        "pickup_location": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "delivery_location": {"lat": order.delivery_lat, "lng": order.delivery_lng},
        "rider": rider_payload,
        "eta_seconds": order.eta_seconds,
        "delay_reason": order.delay_reason,
        "cancel_reason": order.cancel_reason,
        "timestamps": {
            "created_at": _iso_or_none(order.created_at),
            "paid_at": _iso_or_none(order.paid_at),
            "accepted_at": _iso_or_none(order.accepted_at),
            "ready_at": _iso_or_none(order.ready_at),
            "picked_up_at": _iso_or_none(order.picked_up_at),
            "delivered_at": _iso_or_none(order.delivered_at),
            "cancelled_at": _iso_or_none(order.cancelled_at),
            "updated_at": _iso_or_none(order.updated_at),
        },
        "last_event_id": int(last_event_id) if last_event_id is not None else None,
    }


def _parse_notification_type(raw_data: object) -> str | None:
    if raw_data is None:
        return None
    try:
        parsed = json.loads(str(raw_data))
    except (ValueError, TypeError):
        logger.warning("Ignoring malformed tracking Pub/Sub message")
        return None
    if not isinstance(parsed, dict):
        logger.warning("Ignoring non-object tracking Pub/Sub message")
        return None
    event_type = parsed.get("event_type")
    if event_type not in _VALID_NOTIFICATION_TYPES:
        logger.warning("Ignoring unknown tracking Pub/Sub event_type")
        return None
    return str(event_type)


async def _safe_close_pubsub(pubsub: PubSub | None, channel: str) -> None:
    if pubsub is None:
        return
    try:
        await pubsub.unsubscribe(channel)
    except Exception as exc:
        logger.warning(
            "Failed to unsubscribe tracking Pub/Sub channel",
            extra={"channel": channel, "error_type": type(exc).__name__},
        )
    finally:
        try:
            await pubsub.aclose()
        except Exception as exc:
            logger.warning(
                "Failed to close tracking Pub/Sub connection",
                extra={"channel": channel, "error_type": type(exc).__name__},
            )


async def _try_subscribe(
    redis_client_provider: Callable[[], Redis | None],
    channel: str,
) -> PubSub | None:
    client = redis_client_provider()
    if client is None:
        return None
    pubsub: PubSub | None = None
    try:
        pubsub = client.pubsub()
        await pubsub.subscribe(channel)
        return pubsub
    except asyncio.CancelledError:
        await _safe_close_pubsub(pubsub, channel)
        raise
    except Exception as exc:
        logger.warning(
            "Redis Pub/Sub unavailable for order tracking; using PG reconciliation",
            extra={"channel": channel, "error_type": type(exc).__name__},
        )
        await _safe_close_pubsub(pubsub, channel)
        return None


async def _fetch_snapshot_short_lived(
    session_factory: async_sessionmaker[AsyncSession],
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> dict[str, Any]:
    async with session_factory() as session:
        return await build_tracking_snapshot(
            session,
            order_id,
            actor=actor,
            actor_id=actor_id,
        )


def _event_id_from_snapshot(snapshot: dict[str, Any]) -> str | None:
    last_id = snapshot.get("last_event_id")
    return str(last_id) if last_id is not None else None


async def stream_order_tracking(
    *,
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client_provider: Callable[[], Redis | None],
    request: Request,
    initial_snapshot: dict[str, Any] | None = None,
    heartbeat_seconds: float | None = None,
    reconcile_seconds: float | None = None,
    resubscribe_backoff_seconds: float = 2.0,
) -> AsyncGenerator[str, None]:
    """Yield SSE frames backed by authoritative short-lived PostgreSQL snapshots.

    Subscription setup happens BEFORE fetching the initial snapshot (when not already
    supplied) so events published concurrently are never lost in the subscribe gap.
    Every Pub/Sub message is treated solely as a wake-up hint triggering a fresh
    PostgreSQL read. On disconnect, cancellation, or error, Pub/Sub is cleanly closed.
    """
    cfg = get_settings()
    hb_interval = cfg.tracking_heartbeat_seconds if heartbeat_seconds is None else heartbeat_seconds
    rec_interval = (
        cfg.tracking_reconcile_seconds if reconcile_seconds is None else reconcile_seconds
    )
    channel = tracking_channel(order_id)
    pubsub: PubSub | None = None

    try:
        # 1. Subscribe FIRST so no notification is lost between snapshot read and subscribe.
        pubsub = await _try_subscribe(redis_client_provider, channel)

        # 2. Emit initial authoritative PostgreSQL snapshot.
        snapshot = (
            initial_snapshot
            if initial_snapshot is not None
            else await _fetch_snapshot_short_lived(session_factory, order_id, actor, actor_id)
        )
        last_snapshot = snapshot
        last_sig = _snapshot_signature(snapshot)
        yield format_sse_event(
            "snapshot",
            snapshot,
            event_id=_event_id_from_snapshot(snapshot),
        )

        # 3. Terminate immediately after final snapshot for terminal orders.
        if snapshot["status"] in TERMINAL_TRACKING_STATUSES:
            return

        now_mono = time.monotonic()
        next_heartbeat_at = now_mono + hb_interval
        next_reconcile_at = now_mono + rec_interval
        current_backoff = max(0.1, resubscribe_backoff_seconds)
        next_resubscribe_at = now_mono + current_backoff

        while True:
            if await request.is_disconnected():
                return

            now_mono = time.monotonic()
            wait_timeout = max(
                0.05,
                min(
                    _MAX_DISCONNECT_POLL_SECONDS,
                    next_heartbeat_at - now_mono,
                    next_reconcile_at - now_mono,
                ),
            )
            hint_event: str | None = None
            should_refresh = False

            if pubsub is not None:
                try:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=wait_timeout,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "Redis Pub/Sub read failed; switching to PG reconciliation",
                        extra={"order_id": str(order_id), "error_type": type(exc).__name__},
                    )
                    await _safe_close_pubsub(pubsub, channel)
                    pubsub = None
                    next_resubscribe_at = time.monotonic() + current_backoff
                else:
                    if message is not None and message.get("type") == "message":
                        parsed = _parse_notification_type(message.get("data"))
                        if parsed is not None:
                            hint_event = parsed
                            should_refresh = True
            else:
                if now_mono >= next_resubscribe_at:
                    pubsub = await _try_subscribe(redis_client_provider, channel)
                    if pubsub is not None:
                        current_backoff = max(0.1, resubscribe_backoff_seconds)
                        should_refresh = True
                    else:
                        current_backoff = min(
                            current_backoff * 2.0, _MAX_RESUBSCRIBE_BACKOFF_SECONDS
                        )
                        next_resubscribe_at = time.monotonic() + current_backoff
                else:
                    await asyncio.sleep(wait_timeout)

            now_mono = time.monotonic()
            if now_mono >= next_reconcile_at:
                should_refresh = True
                next_reconcile_at = now_mono + rec_interval

            if should_refresh:
                try:
                    fresh = await _fetch_snapshot_short_lived(
                        session_factory, order_id, actor, actor_id
                    )
                except (ForbiddenError, NotFoundError, UnauthorizedError):
                    # Access revoked or order deleted mid-stream -> terminate cleanly.
                    return
                except Exception as exc:
                    logger.error(
                        "PostgreSQL tracking snapshot refresh failed",
                        extra={"order_id": str(order_id), "error_type": type(exc).__name__},
                    )
                else:
                    fresh_sig = _snapshot_signature(fresh)
                    if fresh_sig != last_sig:
                        event_name = _classify_change(last_snapshot, fresh, hint_event)
                        last_snapshot = fresh
                        last_sig = fresh_sig
                        yield format_sse_event(
                            event_name,
                            fresh,
                            event_id=_event_id_from_snapshot(fresh),
                        )
                        if fresh["status"] in TERMINAL_TRACKING_STATUSES:
                            return

            now_mono = time.monotonic()
            if now_mono >= next_heartbeat_at:
                next_heartbeat_at = now_mono + hb_interval
                yield format_sse_event(
                    "heartbeat",
                    {
                        "order_id": str(order_id),
                        "timestamp": datetime.now(tz=UTC).isoformat(),
                    },
                )
    finally:
        await _safe_close_pubsub(pubsub, channel)
