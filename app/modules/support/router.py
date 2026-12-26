"""Support and ops delay classification API routes (M8)."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import get_current_user, require_roles
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import Order
from app.db.session import get_db_session
from app.modules.support.agent import answer_support_question
from app.modules.support.schemas import (
    DelayedOrderItem,
    DelayReasonCount,
    DelaySummaryResponse,
    SupportAskRequest,
    SupportAskResponse,
)

router = APIRouter(tags=["support"])


@router.post("/api/support/ask", response_model=SupportAskResponse)
async def post_support_ask(
    payload: SupportAskRequest,
    actor: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> SupportAskResponse:
    """Answer an order support question using real backend tools (with deterministic fallback)."""
    return await answer_support_question(session=session, actor=actor, payload=payload)


@router.get("/api/ops/delays", response_model=DelaySummaryResponse)
async def get_ops_delays(
    _admin: AuthenticatedUser = Depends(require_roles(UserRole.ADMIN)),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> DelaySummaryResponse:
    """Return aggregated delay reason classifications and recent delayed orders (admin only)."""
    count_rows = (
        await session.execute(
            select(Order.delay_reason, func.count(Order.id))
            .where(Order.delay_reason.is_not(None))
            .group_by(Order.delay_reason)
            .order_by(func.count(Order.id).desc(), Order.delay_reason.asc())
        )
    ).all()

    order_rows = (
        await session.execute(
            select(Order)
            .where(Order.delay_reason.is_not(None))
            .order_by(Order.updated_at.desc())
            .limit(100)
        )
    ).scalars().all()

    return DelaySummaryResponse(
        counts=[
            DelayReasonCount(delay_reason=str(reason), count=int(cnt))
            for reason, cnt in count_rows
        ],
        orders=[
            DelayedOrderItem(
                order_id=str(order.id),
                status=order.status.value,
                payment_status=order.payment_status.value,
                delay_reason=str(order.delay_reason),
                eta_seconds=order.eta_seconds,
                restaurant_id=str(order.restaurant_id),
                rider_id=str(order.rider_id) if order.rider_id is not None else None,
                updated_at=order.updated_at.isoformat() if order.updated_at is not None else None,
            )
            for order in order_rows
        ],
    )
