"""Redis GEO rider location store and last-seen timestamp helpers."""

from __future__ import annotations

import logging
import math
import time
import uuid
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import datetime

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.redis_client.client import RedisUnavailableError

logger = logging.getLogger(__name__)

# Centralized Redis keys. Do NOT apply per-rider TTLs to these shared structures.
RIDERS_GEO_KEY = "tomato:riders:locations"
RIDERS_LAST_SEEN_KEY = "tomato:riders:last_seen"

# Atomic compare-and-restore Lua script: only reverts a rider's location if Redis still
# holds the exact heartbeat timestamp written by the failed request. Prevents a late
# rollback compensation from overwriting a newer successful heartbeat.
_CONDITIONAL_RESTORE_LUA = """
local current = redis.call('HGET', KEYS[2], ARGV[1])
if current ~= ARGV[2] then
    return 0
end
if ARGV[3] == 'restore' then
    redis.call('GEOADD', KEYS[1], ARGV[4], ARGV[5], ARGV[1])
    redis.call('HSET', KEYS[2], ARGV[1], ARGV[6])
else
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('HDEL', KEYS[2], ARGV[1])
end
return 1
"""

# Redis GEO uses Web Mercator (EPSG:3857), which bounds latitude to ~[-85.05112878, 85.05112878].
_MIN_LAT = -85.05112878
_MAX_LAT = 85.05112878
_MIN_LNG = -180.0
_MAX_LNG = 180.0


@dataclass(frozen=True, slots=True)
class RiderLocation:
    """Last recorded coordinates for a rider."""

    rider_id: str
    lat: float
    lng: float


@dataclass(frozen=True, slots=True)
class NearbyRider:
    """Nearby rider returned from a Redis GEO search (distance in kilometers)."""

    rider_id: str
    lat: float
    lng: float
    distance_km: float


def _normalize_rider_id(rider_id: uuid.UUID | str) -> str:
    if isinstance(rider_id, uuid.UUID):
        return str(rider_id)
    if not isinstance(rider_id, str) or not rider_id.strip():
        raise ValueError("rider_id must be a non-empty string or UUID")
    return rider_id.strip()


def validate_coordinates(lat: float, lng: float) -> tuple[float, float]:
    """Validate Redis GEO latitude [-85.05112878, 85.05112878] and longitude [-180, 180]."""
    if isinstance(lat, bool) or isinstance(lng, bool):
        raise ValueError("Latitude and longitude must be numeric values")
    try:
        lat_val = float(lat)
        lng_val = float(lng)
    except (TypeError, ValueError) as exc:
        raise ValueError("Latitude and longitude must be numeric values") from exc

    if not (math.isfinite(lat_val) and math.isfinite(lng_val)):
        raise ValueError("Latitude and longitude must be finite numbers")
    if not (_MIN_LAT <= lat_val <= _MAX_LAT):
        raise ValueError(f"Latitude must be between {_MIN_LAT} and {_MAX_LAT}")
    if not (_MIN_LNG <= lng_val <= _MAX_LNG):
        raise ValueError(f"Longitude must be between {_MIN_LNG} and {_MAX_LNG}")
    return lat_val, lng_val


def _validate_radius_and_limit(radius_km: float, limit: int | None) -> tuple[float, int | None]:
    if isinstance(radius_km, bool):
        raise ValueError("radius_km must be a positive number")
    try:
        radius_val = float(radius_km)
    except (TypeError, ValueError) as exc:
        raise ValueError("radius_km must be a positive number") from exc
    if not math.isfinite(radius_val) or radius_val <= 0:
        raise ValueError("radius_km must be a positive finite number")

    if limit is None:
        return radius_val, None
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("limit must be a positive integer")
    return radius_val, limit


def _normalize_timestamp(timestamp: float | int | datetime | None) -> float:
    if timestamp is None:
        return time.time()
    if isinstance(timestamp, datetime):
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("datetime timestamp must be timezone-aware")
        ts_val = timestamp.timestamp()
    elif isinstance(timestamp, bool):
        raise ValueError("timestamp must be a non-negative finite number or datetime")
    else:
        try:
            ts_val = float(timestamp)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "timestamp must be a non-negative finite number or datetime"
            ) from exc

    if not math.isfinite(ts_val) or ts_val < 0:
        raise ValueError("timestamp must be a non-negative finite number")
    return ts_val


def _format_timestamp(ts_val: float) -> str:
    return f"{ts_val:.6f}"


def _raise_redis_error(operation: str, exc: Exception) -> None:
    logger.error(
        "Redis GEO operation failed",
        extra={"operation": operation, "error_type": type(exc).__name__},
    )
    raise RedisUnavailableError() from None


async def update_rider_location(
    client: Redis,
    rider_id: uuid.UUID | str,
    lat: float,
    lng: float,
    *,
    timestamp: float | int | datetime | None = None,
) -> float:
    """Atomically update a rider's GEO position and last-seen Unix timestamp."""
    member = _normalize_rider_id(rider_id)
    lat_val, lng_val = validate_coordinates(lat, lng)
    ts_val = _normalize_timestamp(timestamp)

    try:
        # Redis GEO stores coordinates in (longitude, latitude) order.
        async with client.pipeline(transaction=True) as pipe:
            pipe.geoadd(RIDERS_GEO_KEY, [lng_val, lat_val, member])
            pipe.hset(RIDERS_LAST_SEEN_KEY, member, _format_timestamp(ts_val))
            await pipe.execute()
    except (RedisError, OSError) as exc:
        _raise_redis_error("update_rider_location", exc)

    return ts_val


async def get_rider_location(
    client: Redis,
    rider_id: uuid.UUID | str,
) -> RiderLocation | None:
    """Retrieve a rider's last known coordinates, or None if absent."""
    member = _normalize_rider_id(rider_id)

    try:
        positions = await client.geopos(RIDERS_GEO_KEY, member)
    except (RedisError, OSError) as exc:
        _raise_redis_error("get_rider_location", exc)

    if not positions or positions[0] is None:
        return None

    lon, lat = positions[0]
    return RiderLocation(rider_id=member, lat=float(lat), lng=float(lon))


async def find_nearby_riders(
    client: Redis,
    lat: float,
    lng: float,
    radius_km: float,
    *,
    limit: int | None = None,
) -> list[NearbyRider]:
    """Find riders within radius_km sorted by ascending distance."""
    lat_val, lng_val = validate_coordinates(lat, lng)
    radius_val, limit_val = _validate_radius_and_limit(radius_km, limit)

    try:
        results = await client.geosearch(
            RIDERS_GEO_KEY,
            longitude=lng_val,
            latitude=lat_val,
            radius=radius_val,
            unit="km",
            sort="ASC",
            count=limit_val,
            withdist=True,
            withcoord=True,
        )
    except (RedisError, OSError) as exc:
        _raise_redis_error("find_nearby_riders", exc)

    nearby: list[NearbyRider] = []
    for entry in results or ():
        member, distance, coords = entry
        res_lng, res_lat = coords
        nearby.append(
            NearbyRider(
                rider_id=str(member),
                lat=float(res_lat),
                lng=float(res_lng),
                distance_km=float(distance),
            )
        )
    return nearby


async def get_rider_last_seen(
    client: Redis,
    rider_id: uuid.UUID | str,
) -> float | None:
    """Retrieve a rider's last-seen Unix timestamp (seconds), or None if absent."""
    member = _normalize_rider_id(rider_id)

    try:
        # redis-py shares HashCommands.hget across sync/async clients (Awaitable[str | None] |
        # str | None), so narrow before awaiting to satisfy strict static type checkers.
        raw_result = client.hget(RIDERS_LAST_SEEN_KEY, member)
        raw_value = await raw_result if isinstance(raw_result, Awaitable) else raw_result
    except (RedisError, OSError) as exc:
        _raise_redis_error("get_rider_last_seen", exc)

    if raw_value is None:
        return None
    return float(raw_value)


async def remove_rider_location(
    client: Redis,
    rider_id: uuid.UUID | str,
) -> bool:
    """Atomically remove a rider from both the GEO index and last-seen hash."""
    member = _normalize_rider_id(rider_id)

    try:
        async with client.pipeline(transaction=True) as pipe:
            pipe.zrem(RIDERS_GEO_KEY, member)
            pipe.hdel(RIDERS_LAST_SEEN_KEY, member)
            geo_removed, last_seen_removed = await pipe.execute()
    except (RedisError, OSError) as exc:
        _raise_redis_error("remove_rider_location", exc)

    return bool(geo_removed or last_seen_removed)


async def restore_rider_location_if_matches(
    client: Redis,
    rider_id: uuid.UUID | str,
    expected_timestamp: float | int | datetime,
    *,
    prev_lat: float | None = None,
    prev_lng: float | None = None,
    prev_timestamp: float | int | datetime | None = None,
) -> bool:
    """Atomically restore or remove a rider's Redis location iff last_seen matches.

    Returns True if Redis matched `expected_timestamp` and applied the revert, or False
    if a newer/different heartbeat is currently stored (leaving it untouched).
    """
    member = _normalize_rider_id(rider_id)
    expected_ts_str = _format_timestamp(_normalize_timestamp(expected_timestamp))

    prev_values = (prev_lat, prev_lng, prev_timestamp)
    if all(v is None for v in prev_values):
        args: list[str] = [member, expected_ts_str, "remove"]
    elif all(v is not None for v in prev_values):
        assert prev_lat is not None and prev_lng is not None and prev_timestamp is not None
        lat_val, lng_val = validate_coordinates(prev_lat, prev_lng)
        prev_ts_str = _format_timestamp(_normalize_timestamp(prev_timestamp))
        args = [member, expected_ts_str, "restore", str(lng_val), str(lat_val), prev_ts_str]
    else:
        raise ValueError(
            "prev_lat, prev_lng, and prev_timestamp must either all be provided or all be None"
        )

    try:
        raw_result = client.eval(
            _CONDITIONAL_RESTORE_LUA,
            2,
            RIDERS_GEO_KEY,
            RIDERS_LAST_SEEN_KEY,
            *args,
        )
        applied = await raw_result if isinstance(raw_result, Awaitable) else raw_result
    except (RedisError, OSError) as exc:
        _raise_redis_error("restore_rider_location_if_matches", exc)

    return bool(applied)
