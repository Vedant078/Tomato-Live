"""Redis 7 integration tests verifying GEO storage, search ordering, timestamps, and cleanup.

Runs when TEST_REDIS_URL is set. Each test uses unique rider IDs and cleans them up on teardown.
"""

from __future__ import annotations

import os
import unittest
import uuid

from redis.asyncio import Redis

from app.redis_client.client import ping_redis
from app.redis_client.geo import (
    find_nearby_riders,
    get_rider_last_seen,
    get_rider_location,
    remove_rider_location,
    update_rider_location,
)

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")


@unittest.skipUnless(TEST_REDIS_URL, "Set TEST_REDIS_URL to run Redis GEO integration tests")
class TestRedisGeoIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_REDIS_URL is not None
        self.client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.created_rider_ids: list[str] = []

    async def asyncTearDown(self) -> None:
        try:
            for rider_id in self.created_rider_ids:
                await remove_rider_location(self.client, rider_id)
        finally:
            await self.client.aclose()

    def _new_rider_id(self) -> str:
        rider_id = f"test-rider-{uuid.uuid4().hex}"
        self.created_rider_ids.append(rider_id)
        return rider_id

    async def test_ping_write_read_and_last_seen(self) -> None:
        self.assertTrue(await ping_redis(self.client))
        rider_id = self._new_rider_id()
        expected_ts = 1735000000.5

        await update_rider_location(
            self.client, rider_id, lat=12.9716, lng=77.5946, timestamp=expected_ts
        )

        location = await get_rider_location(self.client, rider_id)
        self.assertIsNotNone(location)
        assert location is not None
        self.assertEqual(location.rider_id, rider_id)
        # Redis GEO encodes coordinates in a 52-bit geohash (~0.00001 degree precision).
        self.assertAlmostEqual(location.lat, 12.9716, places=4)
        self.assertAlmostEqual(location.lng, 77.5946, places=4)

        last_seen = await get_rider_last_seen(self.client, rider_id)
        self.assertEqual(last_seen, expected_ts)

    async def test_nearby_search_returns_riders_in_distance_order(self) -> None:
        near_id = self._new_rider_id()
        mid_id = self._new_rider_id()
        far_id = self._new_rider_id()

        # Origin: Bengaluru center (12.9716, 77.5946)
        await update_rider_location(self.client, near_id, lat=12.9725, lng=77.5950)
        await update_rider_location(self.client, mid_id, lat=12.9850, lng=77.6050)
        await update_rider_location(self.client, far_id, lat=13.0500, lng=77.6500)

        results = await find_nearby_riders(self.client, lat=12.9716, lng=77.5946, radius_km=5.0)
        returned_ids = [r.rider_id for r in results if r.rider_id in {near_id, mid_id, far_id}]
        self.assertEqual(returned_ids, [near_id, mid_id])

        # Verify ascending distance order across all returned results.
        distances = [r.distance_km for r in results]
        self.assertEqual(distances, sorted(distances))

    async def test_remove_rider_clears_location_and_last_seen(self) -> None:
        rider_id = self._new_rider_id()
        await update_rider_location(self.client, rider_id, lat=12.9716, lng=77.5946)
        self.assertIsNotNone(await get_rider_location(self.client, rider_id))
        self.assertIsNotNone(await get_rider_last_seen(self.client, rider_id))

        removed = await remove_rider_location(self.client, rider_id)
        self.assertTrue(removed)
        self.assertIsNone(await get_rider_location(self.client, rider_id))
        self.assertIsNone(await get_rider_last_seen(self.client, rider_id))
        self.assertFalse(await remove_rider_location(self.client, rider_id))


if __name__ == "__main__":
    unittest.main()
