"""Rider API routes (M4 location heartbeat & M6 offer retrieval/acceptance)."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import require_roles
from app.core.security import AuthenticatedUser, UserRole
from app.db.session import get_db_session
from app.modules.orders.tracking import try_resolve_redis_client
from app.modules.riders.schemas import (
    AcceptOfferResponse,
    RiderLocationResponse,
    RiderLocationUpdateRequest,
    RiderOffersResponse,
)
from app.modules.riders.service import (
    accept_rider_offer,
    list_rider_offers,
    update_rider_heartbeat,
)
from app.redis_client.client import get_redis_client

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def post_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationUpdateRequest,
    actor: AuthenticatedUser = Depends(  # noqa: B008
        require_roles(UserRole.RIDER, UserRole.ADMIN)  # noqa: B008
    ),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    redis_client: Redis = Depends(get_redis_client),  # noqa: B008
) -> RiderLocationResponse:
    """Record a rider location heartbeat (matching rider or admin only)."""
    return await update_rider_heartbeat(
        session=session,
        redis_client=redis_client,
        actor=actor,
        rider_id=rider_id,
        payload=payload,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: uuid.UUID,
    actor: AuthenticatedUser = Depends(  # noqa: B008
        require_roles(UserRole.RIDER, UserRole.ADMIN)  # noqa: B008
    ),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> RiderOffersResponse:
    """List pending, unexpired dispatch offers for a rider (earliest-expiring first)."""
    return await list_rider_offers(session=session, actor=actor, rider_id=rider_id)


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def post_accept_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    request: Request,
    actor: AuthenticatedUser = Depends(  # noqa: B008
        require_roles(UserRole.RIDER, UserRole.ADMIN)  # noqa: B008
    ),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> AcceptOfferResponse:
    """Atomically accept a dispatch offer and assign its order to the rider."""
    redis_client = try_resolve_redis_client(request, get_redis_client)
    return await accept_rider_offer(
        session=session,
        actor=actor,
        rider_id=rider_id,
        offer_id=offer_id,
        redis_client=redis_client,
    )
