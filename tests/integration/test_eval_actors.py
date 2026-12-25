"""End-to-end PostgreSQL + Redis integration test for POST /api/eval/actors.

Runs when both TEST_DATABASE_URL and TEST_REDIS_URL are set. Cleans up all created
database rows and Redis keys in teardown.
"""

from __future__ import annotations

import os
import time
import unittest
import uuid
from unittest.mock import patch

import httpx
from redis.asyncio import Redis
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import AuthenticatedUser, UserRole, decode_access_token
from app.db.models import Actor, Restaurant, Rider
from app.db.session import get_db_session
from app.main import create_app
from app.redis_client.client import get_redis_client
from app.redis_client.geo import get_rider_last_seen, get_rider_location, remove_rider_location

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")


@unittest.skipUnless(
    TEST_DATABASE_URL and TEST_REDIS_URL,
    "Set TEST_DATABASE_URL and TEST_REDIS_URL to run eval actor integration tests",
)
class TestEvalActorsIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.redis_client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.settings = Settings(
            _env_file=None,
            enable_eval_hooks=True,
            jwt_secret="integration-test-jwt-secret-eval-actors",
        )
        self.created_actor_ids: list[uuid.UUID] = []
        self.created_rider_ids: list[uuid.UUID] = []

        app = create_app()

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        app.dependency_overrides[get_db_session] = _override_db
        app.dependency_overrides[get_redis_client] = lambda: self.redis_client
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        try:
            for rider_id in self.created_rider_ids:
                await remove_rider_location(self.redis_client, rider_id)
            if self.created_actor_ids:
                async with self.session_factory() as session:
                    await session.execute(
                        delete(Rider).where(Rider.id.in_(self.created_actor_ids))
                    )
                    await session.execute(
                        delete(Restaurant).where(Restaurant.id.in_(self.created_actor_ids))
                    )
                    await session.execute(
                        delete(Actor).where(Actor.id.in_(self.created_actor_ids))
                    )
                    await session.commit()
        finally:
            await self.redis_client.aclose()
            await self.engine.dispose()

    async def test_seeds_postgres_and_redis_end_to_end(self) -> None:
        before = time.time()
        with (
            patch("app.modules.eval.router.get_settings", return_value=self.settings),
            patch("app.core.security.get_settings", return_value=self.settings),
        ):
            res = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 2,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        after = time.time()

        self.assertEqual(res.status_code, 200)
        body = res.json()
        rider_ids = [uuid.UUID(r["id"]) for r in body["riders"]]
        rest_ids = [uuid.UUID(r["id"]) for r in body["restaurants"]]
        cust_ids = [uuid.UUID(c["id"]) for c in body["customers"]]
        self.created_rider_ids.extend(rider_ids)
        self.created_actor_ids.extend(rider_ids + rest_ids + cust_ids)

        # Verify JWTs.
        for item in body["riders"]:
            self.assertEqual(
                decode_access_token(item["token"], settings=self.settings),
                AuthenticatedUser(user_id=item["id"], role=UserRole.RIDER),
            )

        # Verify PostgreSQL rows.
        async with self.session_factory() as session:
            db_riders = (
                await session.execute(select(Rider).where(Rider.id.in_(rider_ids)))
            ).scalars().all()
            db_restaurants = (
                await session.execute(select(Restaurant).where(Restaurant.id.in_(rest_ids)))
            ).scalars().all()
            db_customers = (
                await session.execute(select(Actor).where(Actor.id.in_(cust_ids)))
            ).scalars().all()

        self.assertEqual(len(db_riders), 2)
        self.assertEqual(len(db_restaurants), 2)
        self.assertEqual(len(db_customers), 1)
        self.assertEqual(db_customers[0].role, UserRole.CUSTOMER)

        for rider in db_riders:
            self.assertTrue(rider.is_online)
            self.assertEqual(rider.capacity, 2)
            self.assertEqual(rider.active_order_count, 0)
            self.assertEqual(rider.last_lat, 12.9716)
            self.assertEqual(rider.last_lng, 77.5946)
            self.assertIsNotNone(rider.last_seen_at)

            # Verify Redis GEO and last_seen match.
            redis_loc = await get_rider_location(self.redis_client, rider.id)
            self.assertIsNotNone(redis_loc)
            assert redis_loc is not None
            self.assertAlmostEqual(redis_loc.lat, 12.9716, places=4)
            self.assertAlmostEqual(redis_loc.lng, 77.5946, places=4)

            last_seen = await get_rider_last_seen(self.redis_client, rider.id)
            self.assertIsNotNone(last_seen)
            assert last_seen is not None
            self.assertTrue(before - 1.0 <= last_seen <= after + 1.0)
            self.assertLess(time.time() - last_seen, self.settings.rider_offline_threshold_seconds)

        # Verify restaurant deterministic offsets around `near`.
        coords = {(round(r.lat, 6), round(r.lng, 6)) for r in db_restaurants}
        self.assertEqual(coords, {(12.9716, 77.5946), (12.9726, 77.5946)})


if __name__ == "__main__":
    unittest.main()
