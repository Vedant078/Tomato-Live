"""Reusable rider online/offline availability helpers derived from heartbeat timestamps."""

from __future__ import annotations

import math
import time
import uuid
from datetime import datetime

from redis.asyncio import Redis

from app.config import get_settings
from app.redis_client.geo import get_rider_last_seen


def _to_unix_seconds(value: datetime | float | int, *, label: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a timestamp number or timezone-aware datetime")
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{label} datetime must be timezone-aware")
        ts = value.timestamp()
    elif isinstance(value, (int, float)):
        ts = float(value)
    else:
        raise ValueError(f"{label} must be a timestamp number or timezone-aware datetime")

    if not math.isfinite(ts) or ts < 0:
        raise ValueError(f"{label} must be a non-negative finite timestamp")
    return ts


def is_rider_online(
    last_seen: datetime | float | int | None,
    *,
    now: datetime | float | int | None = None,
    threshold_seconds: int | None = None,
) -> bool:
    """Return True iff `last_seen` is present and within the configured offline threshold.

    Boundary semantics:
    - `age_seconds <= threshold_seconds` -> online (True)
    - `age_seconds > threshold_seconds`  -> offline (False)
    - `last_seen is None`                -> offline (False)

    Availability is strictly independent of rider carrying capacity (`active_order_count`).
    """
    if last_seen is None:
        return False

    limit = (
        threshold_seconds
        if threshold_seconds is not None
        else get_settings().rider_offline_threshold_seconds
    )
    if isinstance(limit, bool) or limit <= 0:
        raise ValueError("threshold_seconds must be a positive integer")

    last_seen_ts = _to_unix_seconds(last_seen, label="last_seen")
    now_ts = time.time() if now is None else _to_unix_seconds(now, label="now")
    age_seconds = now_ts - last_seen_ts
    return age_seconds <= limit


async def is_rider_online_in_redis(
    redis_client: Redis,
    rider_id: uuid.UUID | str,
    *,
    now: datetime | float | int | None = None,
    threshold_seconds: int | None = None,
) -> bool:
    """Check rider liveness using the Redis last-seen heartbeat store."""
    last_seen = await get_rider_last_seen(redis_client, rider_id)
    return is_rider_online(last_seen, now=now, threshold_seconds=threshold_seconds)
