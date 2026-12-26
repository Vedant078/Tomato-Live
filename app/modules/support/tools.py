"""Allowlisted, actor-authorized backend tools for M8 AI support."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.exceptions import ForbiddenError, NotFoundError, UnauthorizedError
from app.core.security import AuthenticatedUser
from app.db.models import Actor, DispatchOffer, Order, OrderEvent, Rider
from app.modules.orders.tracking import assert_tracking_access, build_tracking_snapshot
from app.modules.support.delay_classifier import classify_delay

logger = logging.getLogger(__name__)

# Fixed allowlist — no cancellation, refund, payment, or mutation tools exist.
ALLOWED_TOOL_NAMES: tuple[str, ...] = (
    "get_order_snapshot",
    "get_order_timeline",
    "get_live_tracking",
    "classify_delay_reason",
)
ALLOWED_TOOL_SET = frozenset(ALLOWED_TOOL_NAMES)

_INACCESSIBLE_ORDER_RESULT: dict[str, Any] = {
    "accessible": False,
    "error": "Order not found or not accessible",
}

# JSON Schema tool definitions shared by Gemini and OpenAI adapters.
TOOL_DEFINITIONS: tuple[dict[str, Any], ...] = (
    {
        "name": "get_order_snapshot",
        "description": (
            "Read authoritative order status, payment status, timestamps, "
            "and assigned rider summary for an authorized order."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {"type": "string", "description": "UUID of the order to look up."}
            },
            "required": ["order_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_order_timeline",
        "description": (
            "Read chronological order lifecycle events and aggregate dispatch offer counts "
            "for an authorized order."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {"type": "string", "description": "UUID of the order."}
            },
            "required": ["order_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "get_live_tracking",
        "description": (
            "Read authoritative live tracking data including assigned rider coordinates "
            "(if available) and stored ETA (if available) for an authorized order."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {"type": "string", "description": "UUID of the order."}
            },
            "required": ["order_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "classify_delay_reason",
        "description": (
            "Classify the delay reason for an authorized order using real PostgreSQL "
            "timestamps, offer counts, and rider presence."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {"type": "string", "description": "UUID of the order."}
            },
            "required": ["order_id"],
            "additionalProperties": False,
        },
    },
)


def _validate_tool_order_id(
    arguments: object,
    *,
    pinned_order_id: uuid.UUID | None,
) -> tuple[uuid.UUID | None, str | None]:
    if not isinstance(arguments, dict):
        return None, "Tool arguments must be a JSON object"
    extra_keys = set(arguments.keys()) - {"order_id"}
    if extra_keys:
        return None, "Unexpected tool arguments"
    raw_id = arguments.get("order_id")
    if not isinstance(raw_id, str) or not raw_id.strip():
        return None, "order_id must be a valid UUID string"
    try:
        parsed_id = uuid.UUID(raw_id.strip())
    except ValueError:
        return None, "order_id must be a valid UUID string"

    # Pin tool calls to the request's order_id when provided to block ID-swap prompt injection.
    if pinned_order_id is not None and parsed_id != pinned_order_id:
        return None, "Order not found or not accessible"
    return parsed_id, None


async def _load_authorized_order(
    session: AsyncSession,
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> Order | None:
    """Return the Order iff caller exists and passes M3 visibility rules; else None."""
    db_role = (
        await session.execute(select(Actor.role).where(Actor.id == actor_id))
    ).scalar_one_or_none()
    if db_role != actor.role:
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    order = (
        await session.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        return None
    try:
        assert_tracking_access(order, actor, actor_id)
    except ForbiddenError:
        # Never disclose whether another user's order exists.
        return None
    return order


async def _run_order_snapshot_or_tracking(
    session: AsyncSession,
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> dict[str, Any]:
    try:
        snap = await build_tracking_snapshot(
            session,
            order_id,
            actor=actor,
            actor_id=actor_id,
            verify_actor_role=True,
        )
    except (ForbiddenError, NotFoundError):
        return dict(_INACCESSIBLE_ORDER_RESULT)
    return {"accessible": True, **snap}


async def _run_order_timeline(
    session: AsyncSession,
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> dict[str, Any]:
    order = await _load_authorized_order(session, order_id, actor, actor_id)
    if order is None:
        return dict(_INACCESSIBLE_ORDER_RESULT)

    events = (
        await session.execute(
            select(
                OrderEvent.id,
                OrderEvent.event_type,
                OrderEvent.from_status,
                OrderEvent.to_status,
                OrderEvent.created_at,
            )
            .where(OrderEvent.order_id == order.id)
            .order_by(OrderEvent.id.asc())
            .limit(50)
        )
    ).all()

    offer_rows = (
        await session.execute(
            select(DispatchOffer.status, func.count(DispatchOffer.id))
            .where(DispatchOffer.order_id == order.id)
            .group_by(DispatchOffer.status)
        )
    ).all()
    offer_counts = {status.value: int(count) for status, count in offer_rows}

    return {
        "accessible": True,
        "order_id": str(order.id),
        "events": [
            {
                "id": int(ev_id),
                "event_type": ev_type,
                "from_status": from_st.value if from_st is not None else None,
                "to_status": to_st.value if to_st is not None else None,
                "created_at": created_at.isoformat(),
            }
            for ev_id, ev_type, from_st, to_st, created_at in events
        ],
        "dispatch_offer_counts": offer_counts,
    }


async def _run_classify_delay(
    session: AsyncSession,
    order_id: uuid.UUID,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
) -> dict[str, Any]:
    order = await _load_authorized_order(session, order_id, actor, actor_id)
    if order is None:
        return dict(_INACCESSIBLE_ORDER_RESULT)

    rider: Rider | None = None
    if order.rider_id is not None:
        rider = (
            await session.execute(select(Rider).where(Rider.id == order.rider_id))
        ).scalar_one_or_none()

    offer_rows = (
        await session.execute(
            select(DispatchOffer.status, func.count(DispatchOffer.id))
            .where(DispatchOffer.order_id == order.id)
            .group_by(DispatchOffer.status)
        )
    ).all()
    offer_counts = {status.value: int(count) for status, count in offer_rows}

    threshold = get_settings().rider_offline_threshold_seconds
    now = datetime.now(tz=UTC)
    reason = classify_delay(
        order,
        rider=rider,
        offer_status_counts=offer_counts,
        now=now,
        offline_threshold_seconds=threshold,
    )

    # Persist ops classification on orders.delay_reason (never modifies status/payment/rider).
    if order.delay_reason != reason:
        try:
            order.delay_reason = reason
            await session.commit()
        except Exception as exc:
            await session.rollback()
            logger.warning(
                "Failed to persist computed delay_reason",
                extra={"order_id": str(order.id), "error_type": type(exc).__name__},
            )

    return {
        "accessible": True,
        "order_id": str(order.id),
        "status": order.status.value,
        "delay_reason": reason,
        "eta_seconds": order.eta_seconds,
        "dispatch_offer_counts": offer_counts,
        "evaluated_at": now.isoformat(),
    }


async def execute_support_tool(
    session: AsyncSession,
    tool_name: str,
    arguments: object,
    *,
    actor: AuthenticatedUser,
    actor_id: uuid.UUID,
    pinned_order_id: uuid.UUID | None,
) -> dict[str, Any]:
    """Validate and execute one allowlisted backend support tool with actor authorization."""
    if tool_name not in ALLOWED_TOOL_SET:
        return {"accessible": False, "error": "Unsupported tool requested"}

    order_id, err = _validate_tool_order_id(arguments, pinned_order_id=pinned_order_id)
    if err is not None or order_id is None:
        return {"accessible": False, "error": err or "Invalid tool arguments"}

    if tool_name in ("get_order_snapshot", "get_live_tracking"):
        return await _run_order_snapshot_or_tracking(session, order_id, actor, actor_id)
    if tool_name == "get_order_timeline":
        return await _run_order_timeline(session, order_id, actor, actor_id)
    return await _run_classify_delay(session, order_id, actor, actor_id)
