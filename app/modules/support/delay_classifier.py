"""Deterministic, grounded delay reason classifier based on real order/offer/rider data."""

from __future__ import annotations

from datetime import UTC, datetime

from app.db.models import DispatchOfferStatus, Order, OrderStatus, PaymentStatus, Rider
from app.modules.riders.availability import is_rider_online

# Operational SLA thresholds (seconds) used solely for classifying delay causes.
PREP_DELAY_THRESHOLD_SECONDS = 15 * 60
NO_RIDER_DELAY_THRESHOLD_SECONDS = 2 * 60
PICKUP_DELAY_THRESHOLD_SECONDS = 10 * 60
DEFAULT_TRANSIT_DELAY_THRESHOLD_SECONDS = 30 * 60


def classify_delay(
    order: Order,
    *,
    rider: Rider | None,
    offer_status_counts: dict[str, int],
    now: datetime | None = None,
    offline_threshold_seconds: int = 60,
) -> str:
    """Compute a grounded delay classification from PostgreSQL state (PRD §5.7)."""
    current = datetime.now(tz=UTC) if now is None else now

    if order.status == OrderStatus.CANCELLED:
        return "CANCELLED"
    if order.status == OrderStatus.DELIVERED:
        return "ON_TIME"

    if order.status == OrderStatus.PLACED:
        if order.payment_status != PaymentStatus.SUCCEEDED:
            return "PAYMENT_PENDING"
        return "ON_TIME"

    if order.status == OrderStatus.ACCEPTED:
        ref = order.accepted_at or order.created_at
        if (current - ref).total_seconds() > PREP_DELAY_THRESHOLD_SECONDS:
            return "RESTAURANT_PREP_DELAY"
        return "ON_TIME"

    if order.status == OrderStatus.READY:
        if order.rider_id is None:
            expired_count = offer_status_counts.get(DispatchOfferStatus.EXPIRED.value, 0)
            ref = order.ready_at or order.updated_at or order.created_at
            if (
                expired_count > 0
                or (current - ref).total_seconds() > NO_RIDER_DELAY_THRESHOLD_SECONDS
            ):
                return "NO_RIDER_AVAILABLE"
            return "ON_TIME"

        if rider is None or not rider.is_online or not is_rider_online(
            rider.last_seen_at,
            now=current,
            threshold_seconds=offline_threshold_seconds,
        ):
            return "RIDER_OFFLINE"

        ref = order.updated_at or order.ready_at or order.created_at
        if (current - ref).total_seconds() > PICKUP_DELAY_THRESHOLD_SECONDS:
            return "PICKUP_DELAY"
        return "ON_TIME"

    if order.status == OrderStatus.PICKED_UP:
        if rider is None or not rider.is_online or not is_rider_online(
            rider.last_seen_at,
            now=current,
            threshold_seconds=offline_threshold_seconds,
        ):
            return "RIDER_OFFLINE"

        ref = order.picked_up_at or order.updated_at or order.created_at
        threshold = (
            order.eta_seconds
            if order.eta_seconds is not None and order.eta_seconds > 0
            else DEFAULT_TRANSIT_DELAY_THRESHOLD_SECONDS
        )
        if (current - ref).total_seconds() > threshold:
            return "TRANSIT_DELAY"
        return "ON_TIME"

    return "ON_TIME"
