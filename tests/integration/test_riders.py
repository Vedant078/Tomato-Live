"""Live PostgreSQL 16 + Redis 7 integration tests for M4 rider location & availability.

Runs when both TEST_DATABASE_URL and TEST_REDIS_URL are set. Cleans up all test data.
"""

from __future__ import annotations

import asyncio
import os
import time
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import httpx
from redis.asyncio import Redis
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import UserRole, create_access_token
from app.db.models import Actor, Rider
from app.db.session import get_db_session
from app.main import create_app
from app.modules.riders.availability import is_rider_online_in_redis
from app.redis_client.client import RedisUnavailableError, get_redis_client
from app.redis_client.geo import (
    RIDERS_GEO_KEY,
    get_rider_last_seen,
    get_rider_location,
    remove_rider_location,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")


@unittest.skipUnless(
    TEST_DATABASE_URL and TEST_REDIS_URL,
    "Set TEST_DATABASE_URL and TEST_REDIS_URL to run rider integration tests",
)
class TestRiderLocationIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.redis_client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-riders-m4",
            rider_offline_threshold_seconds=60,
        )

        self.rider_id = uuid.uuid4()
        async with self.session_factory() as session:
            session.add(Actor(id=self.rider_id, role=UserRole.RIDER, name="Loc Test Rider"))
            await session.flush()
            session.add(
                Rider(id=self.rider_id, capacity=2, active_order_count=0, is_online=False)
            )
            await session.commit()

        self.rider_tok = create_access_token(
            str(self.rider_id), UserRole.RIDER, settings=self.settings
        )
        self.app = create_app()

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_redis_client] = lambda: self.redis_client
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()
        try:
            await remove_rider_location(self.redis_client, self.rider_id)
            async with self.session_factory() as session:
                await session.execute(delete(Rider).where(Rider.id == self.rider_id))
                await session.execute(delete(Actor).where(Actor.id == self.rider_id))
                await session.commit()
        finally:
            await self.redis_client.aclose()
            await self.engine.dispose()

    async def test_location_updates_persist_and_replace_geo_member(self) -> None:
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r1 = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
            r2 = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9850, "lng": 77.6100, "heading": 180.0, "speed_mps": 5.0},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )

        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r2.status_code, 200)
        ts1 = datetime.fromisoformat(r1.json()["last_seen_at"])
        ts2 = datetime.fromisoformat(r2.json()["last_seen_at"])
        self.assertGreaterEqual(ts2, ts1)

        # Verify PostgreSQL reflects the latest heartbeat.
        async with self.session_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
        self.assertTrue(db_rider.is_online)
        self.assertEqual(db_rider.last_lat, 12.9850)
        self.assertEqual(db_rider.last_lng, 77.6100)
        self.assertIsNotNone(db_rider.last_seen_at)

        # Verify Redis GEO updated in place (no duplicate member) and last_seen matches.
        geo_loc = await get_rider_location(self.redis_client, self.rider_id)
        self.assertIsNotNone(geo_loc)
        assert geo_loc is not None
        self.assertAlmostEqual(geo_loc.lat, 12.9850, places=4)
        self.assertAlmostEqual(geo_loc.lng, 77.6100, places=4)
        self.assertEqual(await self.redis_client.zcard(RIDERS_GEO_KEY), 1)

        last_seen = await get_rider_last_seen(self.redis_client, self.rider_id)
        assert last_seen is not None
        self.assertAlmostEqual(last_seen, ts2.timestamp(), places=3)

        # Online within threshold, offline beyond threshold.
        self.assertTrue(
            await is_rider_online_in_redis(
                self.redis_client, self.rider_id, now=last_seen + 60, threshold_seconds=60
            )
        )
        self.assertFalse(
            await is_rider_online_in_redis(
                self.redis_client, self.rider_id, now=last_seen + 61, threshold_seconds=60
            )
        )

    async def test_invalid_coordinates_modify_neither_store(self) -> None:
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 85.1, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(res.status_code, 422)

        async with self.session_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
        self.assertFalse(db_rider.is_online)
        self.assertIsNone(db_rider.last_lat)
        self.assertIsNone(await get_rider_location(self.redis_client, self.rider_id))
        self.assertIsNone(await get_rider_last_seen(self.redis_client, self.rider_id))

    async def test_redis_failure_rolls_back_db_without_false_success(self) -> None:
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch(
                "app.modules.riders.service.update_rider_location",
                AsyncMock(side_effect=RedisUnavailableError()),
            ),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(res.status_code, 503)
        self.assertEqual(res.json()["error"]["code"], "REDIS_UNAVAILABLE")

        async with self.session_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
        self.assertFalse(db_rider.is_online)
        self.assertIsNone(db_rider.last_lat)
        self.assertIsNone(await get_rider_location(self.redis_client, self.rider_id))

    async def test_pg_commit_failure_restores_previous_redis_state(self) -> None:
        # Seed initial valid heartbeat first.
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_init = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(r_init.status_code, 200)
        init_ts = datetime.fromisoformat(r_init.json()["last_seen_at"]).timestamp()

        # Now force PG commit to fail on a second update; Redis must revert to initial location.
        original_factory = self.session_factory

        class _FailingCommitSession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            async def commit(self) -> None:
                raise RuntimeError("simulated rider commit failure")

        async def _override_failing_db():
            async with original_factory() as session:
                yield _FailingCommitSession(session)

        self.app.dependency_overrides[get_db_session] = _override_failing_db
        with patch("app.core.security.get_settings", return_value=self.settings):
            r_fail = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 13.0500, "lng": 77.6500},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(r_fail.status_code, 500)
        self.assertNotIn("simulated rider commit failure", r_fail.text)

        geo_loc = await get_rider_location(self.redis_client, self.rider_id)
        self.assertIsNotNone(geo_loc)
        assert geo_loc is not None
        self.assertAlmostEqual(geo_loc.lat, 12.9716, places=4)
        self.assertAlmostEqual(geo_loc.lng, 77.5946, places=4)
        last_seen = await get_rider_last_seen(self.redis_client, self.rider_id)
        assert last_seen is not None
        self.assertAlmostEqual(last_seen, init_ts, places=3)

        # Ensure a silent rider can become online again on a subsequent valid heartbeat.
        async def _override_ok_db():
            async with original_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_ok_db
        async with original_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            db_rider.last_seen_at = datetime.now(tz=UTC) - timedelta(seconds=120)
            db_rider.is_online = False
            await session.commit()

        before = time.time()
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_recover = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9720, "lng": 77.5950},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(r_recover.status_code, 200)
        self.assertTrue(r_recover.json()["is_online"])
        self.assertGreaterEqual(
            datetime.fromisoformat(r_recover.json()["last_seen_at"]).timestamp(), before - 1.0
        )

    async def test_failed_older_compensation_never_overwrites_newer_heartbeat(self) -> None:
        # 1. Seed initial committed location (S0).
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_init = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(r_init.status_code, 200)

        a_rolled_back = asyncio.Event()
        b_committed = asyncio.Event()
        original_factory = self.session_factory

        # Request A uses a controlled session that writes to real Redis, fails commit(),
        # rolls back (releasing the real PG row lock), and pauses BEFORE Redis compensation
        # until Request B has committed a newer location.
        class _RequestASession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            async def commit(self) -> None:
                raise RuntimeError("simulated Request A commit failure")

            async def rollback(self) -> None:
                await self._inner.rollback()
                a_rolled_back.set()
                await asyncio.wait_for(b_committed.wait(), timeout=5.0)

        request_count = 0

        async def _override_db():
            nonlocal request_count
            request_count += 1
            if request_count == 1:
                async with original_factory() as session:
                    yield _RequestASession(session)
            else:
                async with original_factory() as session:
                    yield session

        self.app.dependency_overrides[get_db_session] = _override_db

        async def _run_request_a() -> httpx.Response:
            return await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 13.0000, "lng": 77.6000},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )

        async def _run_request_b() -> httpx.Response:
            await asyncio.wait_for(a_rolled_back.wait(), timeout=5.0)
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9900, "lng": 77.6200},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
            b_committed.set()
            return res

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            res_a, res_b = await asyncio.gather(_run_request_a(), _run_request_b())

        self.assertEqual(res_a.status_code, 500)
        self.assertEqual(res_b.status_code, 200)
        b_ts = datetime.fromisoformat(res_b.json()["last_seen_at"]).timestamp()

        # Both PostgreSQL and Redis MUST hold Request B's newer committed state —
        # NOT initial S0 and NOT failed Request A.
        async with original_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
        self.assertEqual(db_rider.last_lat, 12.9900)
        self.assertEqual(db_rider.last_lng, 77.6200)
        assert db_rider.last_seen_at is not None
        self.assertAlmostEqual(db_rider.last_seen_at.timestamp(), b_ts, places=3)

        geo_loc = await get_rider_location(self.redis_client, self.rider_id)
        self.assertIsNotNone(geo_loc)
        assert geo_loc is not None
        self.assertAlmostEqual(geo_loc.lat, 12.9900, places=4)
        self.assertAlmostEqual(geo_loc.lng, 77.6200, places=4)

        redis_ts = await get_rider_last_seen(self.redis_client, self.rider_id)
        self.assertIsNotNone(redis_ts)
        assert redis_ts is not None
        self.assertAlmostEqual(redis_ts, b_ts, places=3)


if __name__ == "__main__":
    unittest.main()
