"""Redis-backed dispatch queue and delayed retry scheduler (at-least-once delivery)."""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Awaitable

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.redis_client.client import RedisUnavailableError

logger = logging.getLogger(__name__)

# Centralized Redis keys (contain only order UUIDs — zero secrets or PII).
DISPATCH_QUEUE_KEY = "tomato:dispatch:queue"
DISPATCH_RETRY_ZSET_KEY = "tomato:dispatch:retry"

# Atomically move due order IDs from the delayed retry ZSET into the ready LIST.
_PROMOTE_DUE_RETRIES_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #due > 0 then
    for _, member in ipairs(due) do
        redis.call('ZREM', KEYS[1], member)
        redis.call('LPUSH', KEYS[2], member)
    end
end
return #due
"""


def _raise_queue_error(operation: str, exc: Exception) -> None:
    logger.error(
        "Redis dispatch queue operation failed",
        extra={"operation": operation, "error_type": type(exc).__name__},
    )
    raise RedisUnavailableError() from None


def _serialize_job(order_id: uuid.UUID) -> str:
    return json.dumps({"order_id": str(order_id)}, separators=(",", ":"))


def _deserialize_order_id(raw_value: str) -> uuid.UUID | None:
    try:
        parsed = json.loads(raw_value)
        if not isinstance(parsed, dict) or "order_id" not in parsed:
            return None
        return uuid.UUID(str(parsed["order_id"]))
    except (ValueError, TypeError):
        # Support bare UUID payloads defensively if ever enqueued manually.
        try:
            return uuid.UUID(raw_value.strip())
        except (ValueError, AttributeError):
            logger.warning("Ignoring malformed dispatch queue message")
            return None


async def enqueue_dispatch_job(client: Redis, order_id: uuid.UUID) -> None:
    """Push a dispatch job onto the FIFO ready queue (LPUSH paired with BRPOP)."""
    payload = _serialize_job(order_id)
    try:
        raw_res = client.lpush(DISPATCH_QUEUE_KEY, payload)
        if isinstance(raw_res, Awaitable):
            await raw_res
    except (RedisError, OSError) as exc:
        _raise_queue_error("enqueue_dispatch_job", exc)


async def pop_dispatch_job(
    client: Redis,
    *,
    timeout_seconds: int = 1,
) -> uuid.UUID | None:
    """Pop one dispatch job with a bounded blocking timeout; returns None on timeout."""
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    try:
        raw_res = client.brpop([DISPATCH_QUEUE_KEY], timeout=timeout_seconds)
        entry = await raw_res if isinstance(raw_res, Awaitable) else raw_res
    except (RedisError, OSError) as exc:
        _raise_queue_error("pop_dispatch_job", exc)

    if not entry:
        return None
    _key, raw_payload = entry
    return _deserialize_order_id(str(raw_payload))


async def schedule_dispatch_retry(
    client: Redis,
    order_id: uuid.UUID,
    *,
    delay_seconds: float,
    now: float | None = None,
    only_if_absent: bool = False,
) -> float:
    """Schedule a delayed retry in the ZSET (deduplicates repeated retries per order).

    When `only_if_absent=True`, uses Redis `ZADD ... NX` so reconciliation never
    overwrites an existing backoff deadline already scheduled for this order.
    """
    if delay_seconds < 0:
        raise ValueError("delay_seconds must be non-negative")
    due_at = (time.time() if now is None else now) + delay_seconds
    member = _serialize_job(order_id)
    try:
        raw_res = client.zadd(DISPATCH_RETRY_ZSET_KEY, {member: due_at}, nx=only_if_absent)
        if isinstance(raw_res, Awaitable):
            await raw_res
    except (RedisError, OSError) as exc:
        _raise_queue_error("schedule_dispatch_retry", exc)
    return due_at


async def promote_due_retries(
    client: Redis,
    *,
    now: float | None = None,
    limit: int = 100,
) -> int:
    """Atomically move due retry jobs from the delayed ZSET to the ready queue."""
    if limit <= 0:
        raise ValueError("limit must be positive")
    cutoff = time.time() if now is None else now
    try:
        raw_res = client.eval(
            _PROMOTE_DUE_RETRIES_LUA,
            2,
            DISPATCH_RETRY_ZSET_KEY,
            DISPATCH_QUEUE_KEY,
            str(cutoff),
            str(limit),
        )
        promoted = await raw_res if isinstance(raw_res, Awaitable) else raw_res
    except (RedisError, OSError) as exc:
        _raise_queue_error("promote_due_retries", exc)
    return int(promoted or 0)
