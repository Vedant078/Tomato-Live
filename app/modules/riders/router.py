"""Rider API routes (M4: location heartbeat updates)."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import require_roles
from app.core.security import AuthenticatedUser, UserRole
from app.db.session import get_db_session
from app.modules.riders.schemas import RiderLocationResponse, RiderLocationUpdateRequest
from app.modules.riders.service import update_rider_heartbeat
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
