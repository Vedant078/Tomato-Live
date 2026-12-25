"""Async Redis client lifecycle management and credential-safe error handling."""

from __future__ import annotations

import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import get_settings
from app.core.exceptions import AppException

logger = logging.getLogger(__name__)

_redis_client: Redis | None = None


class RedisUnavailableError(AppException):
    """Raised when a Redis operation fails without exposing URLs or credentials."""

    default_status_code = 503
    default_error_code = "REDIS_UNAVAILABLE"
    default_message = "Redis service is unavailable"


def get_redis_client() -> Redis:
    """Return the shared async Redis client, creating it lazily on first use.

    Importing this module does not create a client or open a network connection.
    """
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        try:
            _redis_client = Redis.from_url(
                settings.redis_url,
                decode_responses=True,
                health_check_interval=30,
                socket_connect_timeout=5,
                socket_timeout=5,
            )
        except (RedisError, OSError, ValueError) as exc:
            logger.error(
                "Failed to initialize Redis client",
                extra={"operation": "init", "error_type": type(exc).__name__},
            )
            raise RedisUnavailableError() from None
    return _redis_client


async def ping_redis(client: Redis | None = None) -> bool:
    """Verify Redis connectivity using PING without leaking connection details."""
    target = client if client is not None else get_redis_client()
    try:
        return bool(await target.ping())
    except (RedisError, OSError) as exc:
        logger.error(
            "Redis health check failed",
            extra={"operation": "ping", "error_type": type(exc).__name__},
        )
        raise RedisUnavailableError() from None


async def close_redis_client() -> None:
    """Close the shared async Redis client cleanly (idempotent)."""
    global _redis_client
    client = _redis_client
    _redis_client = None
    if client is not None:
        try:
            await client.aclose()
        except (RedisError, OSError) as exc:
            logger.error(
                "Error closing Redis client",
                extra={"operation": "close", "error_type": type(exc).__name__},
            )
            raise RedisUnavailableError() from None
