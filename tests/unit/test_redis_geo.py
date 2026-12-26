"""Unit tests for Redis client lifecycle and GEO rider location helpers."""

from __future__ import annotations

import unittest
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

from redis.exceptions import ConnectionError as RedisConnectionError

import app.redis_client.client as redis_client_mod
from app.redis_client.client import (
    RedisUnavailableError,
    close_redis_client,
    get_redis_client,
    ping_redis,
)
from app.redis_client.geo import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    NearbyRider,
    RiderLocation,
    find_nearby_riders,
    get_rider_last_seen,
    get_rider_location,
    remove_rider_location,
    restore_rider_location_if_matches,
    update_rider_location,
)


def _mock_pipeline(execute_return: object = (1, 1), execute_side_effect: Exception | None = None):
    pipe = MagicMock()
    pipe.__aenter__ = AsyncMock(return_value=pipe)
    pipe.__aexit__ = AsyncMock(return_value=False)
    if execute_side_effect is not None:
        pipe.execute = AsyncMock(side_effect=execute_side_effect)
    else:
        pipe.execute = AsyncMock(return_value=execute_return)
    return pipe


class TestRedisClientLifecycle(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        redis_client_mod._redis_client = None

    async def asyncTearDown(self) -> None:
        redis_client_mod._redis_client = None

    async def test_lazy_client_reused_and_closed(self) -> None:
        fake_client = MagicMock()
        fake_client.ping = AsyncMock(return_value=True)
        fake_client.aclose = AsyncMock(return_value=None)

        with patch("app.redis_client.client.Redis.from_url", return_value=fake_client) as from_url:
            first = get_redis_client()
            second = get_redis_client()
            self.assertIs(first, second)
            from_url.assert_called_once()
            self.assertTrue(from_url.call_args.kwargs["decode_responses"])

            self.assertTrue(await ping_redis())
            await close_redis_client()
            fake_client.aclose.assert_awaited_once()
            self.assertIsNone(redis_client_mod._redis_client)

            # Closing again is a safe no-op.
            await close_redis_client()
            fake_client.aclose.assert_awaited_once()

    async def test_ping_failure_hides_credentials(self) -> None:
        fake_client = MagicMock()
        fake_client.ping = AsyncMock(
            side_effect=RedisConnectionError("redis://:supersecret@host:6379 refused")
        )
        with self.assertRaises(RedisUnavailableError) as ctx:
            await ping_redis(fake_client)
        self.assertNotIn("supersecret", str(ctx.exception))
        self.assertNotIn("redis://", str(ctx.exception))
        self.assertIsNone(ctx.exception.__cause__)


class TestRedisGeoUnit(unittest.IsolatedAsyncioTestCase):
    async def test_update_rider_location_uses_lon_lat_order_and_pipeline(self) -> None:
        rider_id = uuid.uuid4()
        ts = 1735000000.25
        pipe = _mock_pipeline()
        client = MagicMock()
        client.pipeline = MagicMock(return_value=pipe)

        returned_ts = await update_rider_location(
            client, rider_id, lat=12.9716, lng=77.5946, timestamp=ts
        )

        self.assertEqual(returned_ts, ts)
        client.pipeline.assert_called_once_with(transaction=True)
        # Longitude MUST precede latitude for Redis GEOADD.
        pipe.geoadd.assert_called_once_with(RIDERS_GEO_KEY, [77.5946, 12.9716, str(rider_id)])
        pipe.hset.assert_called_once_with(RIDERS_LAST_SEEN_KEY, str(rider_id), f"{ts:.6f}")
        pipe.execute.assert_awaited_once()

    async def test_update_rejects_invalid_coordinates_before_redis(self) -> None:
        client = MagicMock()
        invalid_cases = [
            (85.1, 77.5),
            (-85.1, 77.5),
            (90.0, 77.5),
            (-90.0, 77.5),
            (90.1, 77.5),
            (-90.1, 77.5),
            (12.9, 180.1),
            (12.9, -180.1),
            (float("nan"), 77.5),
            (12.9, float("inf")),
            (True, 77.5),
        ]
        for lat, lng in invalid_cases:
            with self.assertRaises(ValueError):
                await update_rider_location(client, "r-1", lat=lat, lng=lng)
        client.pipeline.assert_not_called()

        for lat, lng in ((85.1, 77.5), (-85.1, 77.5), (90.0, 77.5), (-90.0, 77.5)):
            with self.assertRaises(ValueError):
                await find_nearby_riders(client, lat=lat, lng=lng, radius_km=5.0)
        client.geosearch.assert_not_called()

    async def test_update_accepts_tz_aware_datetime_and_rejects_naive(self) -> None:
        pipe = _mock_pipeline()
        client = MagicMock()
        client.pipeline = MagicMock(return_value=pipe)
        aware = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)

        ts = await update_rider_location(client, "r-1", 12.9, 77.6, timestamp=aware)
        self.assertEqual(ts, aware.timestamp())

        with self.assertRaises(ValueError):
            await update_rider_location(
                client, "r-1", 12.9, 77.6, timestamp=datetime(2026, 12, 25, 12, 0, 0)
            )

    async def test_get_rider_location_and_missing(self) -> None:
        client = MagicMock()
        client.geopos = AsyncMock(return_value=[(77.5946, 12.9716)])
        loc = await get_rider_location(client, "r-1")
        self.assertEqual(loc, RiderLocation(rider_id="r-1", lat=12.9716, lng=77.5946))
        client.geopos.assert_awaited_once_with(RIDERS_GEO_KEY, "r-1")

        client.geopos = AsyncMock(return_value=[None])
        self.assertIsNone(await get_rider_location(client, "r-missing"))

    async def test_find_nearby_riders_arguments_and_ordering(self) -> None:
        client = MagicMock()
        client.geosearch = AsyncMock(
            return_value=[
                ["r-near", 0.4, (77.5950, 12.9720)],
                ["r-far", 1.8, (77.6100, 12.9800)],
            ]
        )

        results = await find_nearby_riders(client, lat=12.9716, lng=77.5946, radius_km=3.0, limit=5)

        client.geosearch.assert_awaited_once_with(
            RIDERS_GEO_KEY,
            longitude=77.5946,
            latitude=12.9716,
            radius=3.0,
            unit="km",
            sort="ASC",
            count=5,
            withdist=True,
            withcoord=True,
        )
        self.assertEqual(
            results,
            [
                NearbyRider(rider_id="r-near", lat=12.9720, lng=77.5950, distance_km=0.4),
                NearbyRider(rider_id="r-far", lat=12.9800, lng=77.6100, distance_km=1.8),
            ],
        )

    async def test_find_nearby_rejects_invalid_radius_and_limit(self) -> None:
        client = MagicMock()
        with self.assertRaises(ValueError):
            await find_nearby_riders(client, 12.9, 77.6, radius_km=0)
        with self.assertRaises(ValueError):
            await find_nearby_riders(client, 12.9, 77.6, radius_km=-2)
        with self.assertRaises(ValueError):
            await find_nearby_riders(client, 12.9, 77.6, radius_km=3, limit=0)
        client.geosearch.assert_not_called()

    async def test_get_rider_last_seen(self) -> None:
        client = MagicMock()
        client.hget = AsyncMock(return_value="1735000123.500000")
        self.assertEqual(await get_rider_last_seen(client, "r-1"), 1735000123.5)
        client.hget.assert_awaited_once_with(RIDERS_LAST_SEEN_KEY, "r-1")

        client.hget = AsyncMock(return_value=None)
        self.assertIsNone(await get_rider_last_seen(client, "r-missing"))

        # Supports non-awaitable str | None return values matching HashCommands.hget's union type.
        client.hget = MagicMock(return_value="1735000999.250000")
        self.assertEqual(await get_rider_last_seen(client, "r-sync"), 1735000999.25)
        client.hget = MagicMock(return_value=None)
        self.assertIsNone(await get_rider_last_seen(client, "r-sync-missing"))

    async def test_remove_rider_location(self) -> None:
        pipe = _mock_pipeline(execute_return=(1, 1))
        client = MagicMock()
        client.pipeline = MagicMock(return_value=pipe)

        self.assertTrue(await remove_rider_location(client, "r-1"))
        client.pipeline.assert_called_once_with(transaction=True)
        pipe.zrem.assert_called_once_with(RIDERS_GEO_KEY, "r-1")
        pipe.hdel.assert_called_once_with(RIDERS_LAST_SEEN_KEY, "r-1")
        pipe.execute.assert_awaited_once()

        pipe_empty = _mock_pipeline(execute_return=(0, 0))
        client.pipeline = MagicMock(return_value=pipe_empty)
        self.assertFalse(await remove_rider_location(client, "r-missing"))

    async def test_restore_rider_location_if_matches_modes_and_validation(self) -> None:
        client = MagicMock()
        client.eval = AsyncMock(return_value=1)
        restored = await restore_rider_location_if_matches(
            client,
            "r-1",
            expected_timestamp=1735000002.0,
            prev_lat=12.9716,
            prev_lng=77.5946,
            prev_timestamp=1735000001.5,
        )
        self.assertTrue(restored)
        self.assertEqual(client.eval.await_args.args[1], 2)
        self.assertEqual(client.eval.await_args.args[2], RIDERS_GEO_KEY)
        self.assertEqual(client.eval.await_args.args[3], RIDERS_LAST_SEEN_KEY)
        self.assertEqual(
            client.eval.await_args.args[4:],
            ("r-1", "1735000002.000000", "restore", "77.5946", "12.9716", "1735000001.500000"),
        )

        # Remove mode when no previous snapshot exists.
        client.eval = AsyncMock(return_value=1)
        removed = await restore_rider_location_if_matches(
            client, "r-1", expected_timestamp=1735000002.0
        )
        self.assertTrue(removed)
        self.assertEqual(
            client.eval.await_args.args[4:],
            ("r-1", "1735000002.000000", "remove"),
        )

        # Mismatch (Lua returns 0) leaves newer heartbeat untouched.
        client.eval = AsyncMock(return_value=0)
        self.assertFalse(
            await restore_rider_location_if_matches(
                client, "r-1", expected_timestamp=1735000002.0
            )
        )

        # Partial prev_* arguments rejected before touching Redis.
        with self.assertRaises(ValueError):
            await restore_rider_location_if_matches(
                client,
                "r-1",
                expected_timestamp=1735000002.0,
                prev_lat=12.9716,
                prev_lng=None,
                prev_timestamp=1735000001.0,
            )

        # Redis errors wrapped safely without exposing credentials.
        client.eval = AsyncMock(
            side_effect=RedisConnectionError("redis://:secretpw@redis:6379 down")
        )
        with self.assertRaises(RedisUnavailableError) as ctx:
            await restore_rider_location_if_matches(
                client, "r-1", expected_timestamp=1735000002.0
            )
        self.assertNotIn("secretpw", str(ctx.exception))
        self.assertIsNone(ctx.exception.__cause__)

    async def test_redis_errors_wrapped_without_exposing_credentials(self) -> None:
        pipe = _mock_pipeline(
            execute_side_effect=RedisConnectionError("redis://:secretpw@redis:6379 down")
        )
        client = MagicMock()
        client.pipeline = MagicMock(return_value=pipe)
        client.geopos = AsyncMock(
            side_effect=RedisConnectionError("redis://:secretpw@redis:6379 down")
        )
        client.geosearch = AsyncMock(
            side_effect=RedisConnectionError("redis://:secretpw@redis:6379 down")
        )
        client.hget = AsyncMock(
            side_effect=RedisConnectionError("redis://:secretpw@redis:6379 down")
        )

        calls = [
            update_rider_location(client, "r-1", 12.9, 77.6),
            get_rider_location(client, "r-1"),
            find_nearby_riders(client, 12.9, 77.6, 5.0),
            get_rider_last_seen(client, "r-1"),
            remove_rider_location(client, "r-1"),
        ]
        for coro in calls:
            with self.assertRaises(RedisUnavailableError) as ctx:
                await coro
            self.assertNotIn("secretpw", str(ctx.exception))
            self.assertNotIn("redis://", str(ctx.exception))
            self.assertIsNone(ctx.exception.__cause__)


if __name__ == "__main__":
    unittest.main()
