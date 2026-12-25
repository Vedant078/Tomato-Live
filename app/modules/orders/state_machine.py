"""Authoritative order lifecycle state machine and role transition matrix (PRD §5.1)."""

from __future__ import annotations

from app.core.security import UserRole
from app.db.models import OrderStatus

TERMINAL_STATUSES: frozenset[OrderStatus] = frozenset(
    {
        OrderStatus.DELIVERED,
        OrderStatus.CANCELLED,
    }
)

# Single source of truth mapping (from_status, to_status) -> roles permitted to execute it.
ALLOWED_TRANSITIONS: dict[tuple[OrderStatus, OrderStatus], frozenset[UserRole]] = {
    (OrderStatus.PLACED, OrderStatus.ACCEPTED): frozenset({UserRole.RESTAURANT, UserRole.ADMIN}),
    (OrderStatus.PLACED, OrderStatus.CANCELLED): frozenset(
        {UserRole.CUSTOMER, UserRole.RESTAURANT, UserRole.ADMIN}
    ),
    (OrderStatus.ACCEPTED, OrderStatus.READY): frozenset({UserRole.RESTAURANT, UserRole.ADMIN}),
    (OrderStatus.ACCEPTED, OrderStatus.CANCELLED): frozenset(
        {UserRole.RESTAURANT, UserRole.ADMIN}
    ),
    (OrderStatus.READY, OrderStatus.PICKED_UP): frozenset({UserRole.RIDER, UserRole.ADMIN}),
    (OrderStatus.READY, OrderStatus.CANCELLED): frozenset({UserRole.RESTAURANT, UserRole.ADMIN}),
    (OrderStatus.PICKED_UP, OrderStatus.DELIVERED): frozenset({UserRole.RIDER, UserRole.ADMIN}),
    (OrderStatus.PICKED_UP, OrderStatus.CANCELLED): frozenset({UserRole.ADMIN}),
}


def is_terminal_status(status: OrderStatus) -> bool:
    """Return True if no transitions are allowed out of `status`."""
    return status in TERMINAL_STATUSES


def get_allowed_roles(
    from_status: OrderStatus,
    to_status: OrderStatus,
) -> frozenset[UserRole] | None:
    """Return roles allowed for `(from_status, to_status)`, or None if the edge is illegal."""
    return ALLOWED_TRANSITIONS.get((from_status, to_status))
