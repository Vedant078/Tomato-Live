"""Flag-gated evaluation hook routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.exceptions import NotFoundError
from app.db.session import get_db_session
from app.modules.eval.schemas import EvalActorsRequest, EvalActorsResponse
from app.modules.eval.service import seed_eval_actors
from app.redis_client.client import get_redis_client

router = APIRouter(prefix="/api/eval", tags=["eval"])


def _require_eval_hooks_enabled() -> None:
    if not get_settings().enable_eval_hooks:
        raise NotFoundError("Not Found", error_code="NOT_FOUND")


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    dependencies=[Depends(_require_eval_hooks_enabled)],
)
async def create_eval_actors(
    payload: EvalActorsRequest,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    redis_client: Redis = Depends(get_redis_client),  # noqa: B008
) -> EvalActorsResponse:
    """Create evaluation riders, restaurants, and customers (only when ENABLE_EVAL_HOOKS=true)."""
    return await seed_eval_actors(session=session, redis_client=redis_client, payload=payload)
