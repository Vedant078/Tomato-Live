"""Kubernetes-style liveness and readiness health probe endpoints."""

from __future__ import annotations

import logging
from typing import Literal

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.db.session import engine
from app.redis_client.client import RedisUnavailableError, ping_redis

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/health", tags=["health"])

DependencyState = Literal["healthy", "unhealthy"]


async def _check_postgres() -> DependencyState:
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return "healthy"
    except Exception as exc:
        logger.error(
            "Readiness check failed for PostgreSQL",
            extra={"dependency": "postgres", "error_type": type(exc).__name__},
        )
        return "unhealthy"


async def _check_redis() -> DependencyState:
    try:
        ok = await ping_redis()
        return "healthy" if ok else "unhealthy"
    except RedisUnavailableError:
        return "unhealthy"
    except Exception as exc:
        logger.error(
            "Readiness check failed for Redis",
            extra={"dependency": "redis", "error_type": type(exc).__name__},
        )
        return "unhealthy"


@router.get("/live")
async def liveness() -> dict[str, str]:
    """Lightweight liveness probe confirming the API process is running."""
    return {"status": "alive"}


@router.get("/ready")
async def readiness() -> JSONResponse:
    """Readiness probe verifying PostgreSQL and Redis connectivity."""
    postgres_state = await _check_postgres()
    redis_state = await _check_redis()
    is_ready = postgres_state == "healthy" and redis_state == "healthy"

    return JSONResponse(
        status_code=200 if is_ready else 503,
        content={
            "status": "ready" if is_ready else "not_ready",
            "dependencies": {
                "postgres": postgres_state,
                "redis": redis_state,
            },
        },
    )
