"""Unit tests for M4 rider location heartbeats, coordinate validation, and availability."""

from __future__ import annotations

import json
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pydantic import ValidationError as PydanticValidationError

from app.config import Settings
from app.core.security import UserRole, create_access_token
from app.db.models import Rider
from app.db.session import get_db_session
from app.main import create_app
from app.modules.riders.availability import is_rider_online, is_rider_online_in_redis
from app.modules.riders.schemas import RiderLocationUpdateRequest
from app.redis_client.client import RedisUnavailableError, get_redis_client


def _make_settings() -> Settings:
    return Settings(
        _env_file=None,
        jwt_secret="unit-test-jwt-secret-key-for-riders-m4",
        rider_offline_threshold_seconds=60,
    )


def _scalar_result(value: object) -> MagicMock:
    result = MagicMock()
    result.scalar_one_or_none.return_value = value
    return result


class _FakeSession:
    def __init__(self, results: list[object]) -> None:
        self._results = list(results)
        self.commit = AsyncMock(return_value=None)
        self.rollback = AsyncMock(return_value=None)
        self.flush = AsyncMock(return_value=None)

    async def execute(self, _stmt: object) -> MagicMock:
        return _scalar_result(self._results.pop(0))


class TestRiderAvailabilityHelper(unittest.TestCase):
    def test_threshold_boundary_and_missing_last_seen(self) -> None:
        now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
        # Missing heartbeat is always offline.
        self.assertFalse(is_rider_online(None, now=now, threshold_seconds=60))
        # Exact threshold (60s ago) is online.
        self.assertTrue(
            is_rider_online(now - timedelta(seconds=60), now=now, threshold_seconds=60)
        )
        # Within threshold (10s ago) is online.
        self.assertTrue(
            is_rider_online(now - timedelta(seconds=10), now=now, threshold_seconds=60)
        )
        # Beyond threshold (60.01s ago) is offline.
        self.assertFalse(
            is_rider_online(now - timedelta(seconds=60.01), now=now, threshold_seconds=60)
        )
        # Numeric Unix timestamp works cleanly.
        now_ts = now.timestamp()
        self.assertTrue(is_rider_online(now_ts - 60, now=now_ts, threshold_seconds=60))
        self.assertFalse(is_rider_online(now_ts - 61, now=now_ts, threshold_seconds=60))

    def test_uses_configured_threshold_and_rejects_naive_datetime(self) -> None:
        settings = _make_settings()
        now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
        with patch("app.modules.riders.availability.get_settings", return_value=settings):
            self.assertTrue(is_rider_online(now - timedelta(seconds=60), now=now))
            self.assertFalse(is_rider_online(now - timedelta(seconds=61), now=now))

        with self.assertRaises(ValueError):
            is_rider_online(datetime(2026, 12, 25, 12, 0, 0), now=now, threshold_seconds=60)
        with self.assertRaises(ValueError):
            is_rider_online(now, now=now, threshold_seconds=0)


class TestRiderAvailabilityRedis(unittest.IsolatedAsyncioTestCase):
    async def test_is_rider_online_in_redis(self) -> None:
        now = 1735100000.0
        redis_client = MagicMock()
        with patch(
            "app.modules.riders.availability.get_rider_last_seen",
            AsyncMock(return_value=now - 30),
        ):
            self.assertTrue(
                await is_rider_online_in_redis(redis_client, "r-1", now=now, threshold_seconds=60)
            )
        with patch(
            "app.modules.riders.availability.get_rider_last_seen",
            AsyncMock(return_value=None),
        ):
            self.assertFalse(
                await is_rider_online_in_redis(redis_client, "r-1", now=now, threshold_seconds=60)
            )


class TestRiderLocationSchemas(unittest.TestCase):
    def test_valid_and_boundary_coordinates(self) -> None:
        valid = RiderLocationUpdateRequest(lat=85.05112878, lng=-180.0, heading=0.0, speed_mps=0.0)
        self.assertEqual(valid.lat, 85.05112878)
        self.assertEqual(valid.lng, -180.0)

        neg = RiderLocationUpdateRequest(lat=-85.05112878, lng=180.0)
        self.assertEqual(neg.lat, -85.05112878)
        self.assertEqual(neg.lng, 180.0)

    def test_rejects_invalid_coordinates_bools_nonfinite_and_extra_fields(self) -> None:
        bad_payloads = [
            {"lat": 85.1, "lng": 77.5},
            {"lat": -85.1, "lng": 77.5},
            {"lat": 90.0, "lng": 77.5},
            {"lat": 12.9, "lng": 180.1},
            {"lat": 12.9, "lng": -180.1},
            {"lat": True, "lng": 77.5},
            {"lat": 12.9, "lng": False},
            {"lat": float("nan"), "lng": 77.5},
            {"lat": 12.9, "lng": float("inf")},
            {"lat": 12.9, "lng": 77.5, "heading": True},
            {"lat": 12.9, "lng": 77.5, "heading": 360.0},
            {"lat": 12.9, "lng": 77.5, "speed_mps": -1.0},
            {"lat": 12.9},
            {"lat": 12.9, "lng": 77.5, "rider_id": str(uuid.uuid4())},
            {"lat": 12.9, "lng": 77.5, "is_online": False},
            {"lat": 12.9, "lng": 77.5, "active_order_count": 0},
        ]
        for payload in bad_payloads:
            with self.assertRaises(PydanticValidationError, msg=f"Should reject {payload!r}"):
                RiderLocationUpdateRequest.model_validate(payload)


class TestRiderLocationEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = _make_settings()
        self.rider_id = uuid.uuid4()
        self.other_rider_id = uuid.uuid4()
        self.admin_id = uuid.uuid4()

        self.rider_tok = create_access_token(
            str(self.rider_id), UserRole.RIDER, settings=self.settings
        )
        self.other_rider_tok = create_access_token(
            str(self.other_rider_id), UserRole.RIDER, settings=self.settings
        )
        self.customer_tok = create_access_token(
            str(uuid.uuid4()), UserRole.CUSTOMER, settings=self.settings
        )
        self.rest_tok = create_access_token(
            str(uuid.uuid4()), UserRole.RESTAURANT, settings=self.settings
        )
        self.admin_tok = create_access_token(
            str(self.admin_id), UserRole.ADMIN, settings=self.settings
        )

        self.rider = Rider(
            id=self.rider_id,
            capacity=2,
            active_order_count=2,  # At full capacity — must STILL stay online!
            is_online=False,
            last_lat=12.9000,
            last_lng=77.5000,
            last_seen_at=datetime(2026, 12, 25, 11, 0, 0, tzinfo=UTC),
        )
        self.session = _FakeSession([UserRole.RIDER, self.rider])
        self.redis_client = MagicMock()
        self.app = create_app()

        async def _override_db():
            yield self.session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_redis_client] = lambda: self.redis_client
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()

    async def test_rider_updates_own_location_independently_of_capacity(self) -> None:
        update_mock = AsyncMock(return_value=1735100000.0)
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946, "heading": 90.0, "speed_mps": 6.5},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )

        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["rider_id"], str(self.rider_id))
        self.assertEqual(body["lat"], 12.9716)
        self.assertEqual(body["lng"], 77.5946)
        self.assertTrue(body["is_online"])
        self.assertEqual(body["offline_threshold_seconds"], 60)
        # Capacity untouched even though rider is at 2/2.
        self.assertEqual(self.rider.active_order_count, 2)
        self.assertEqual(self.rider.capacity, 2)
        self.assertTrue(self.rider.is_online)
        update_mock.assert_awaited_once()
        self.assertEqual(update_mock.await_args.kwargs["timestamp"], self.rider.last_seen_at)
        self.session.commit.assert_awaited_once()

    async def test_auth_ownership_and_missing_actor_checks(self) -> None:
        payload = {"lat": 12.9716, "lng": 77.5946}
        update_mock = AsyncMock()
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
        ):
            res_unauth = await self.client.post(
                f"/api/riders/{self.rider_id}/location", json=payload
            )
            res_cust = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json=payload,
                headers={"Authorization": f"Bearer {self.customer_tok}"},
            )
            res_rest = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json=payload,
                headers={"Authorization": f"Bearer {self.rest_tok}"},
            )
            res_spoof = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json=payload,
                headers={"Authorization": f"Bearer {self.other_rider_tok}"},
            )
        self.assertEqual(res_unauth.status_code, 401)
        self.assertEqual(res_cust.status_code, 403)
        self.assertEqual(res_rest.status_code, 403)
        self.assertEqual(res_spoof.status_code, 403)

        # Missing actor in DB -> 401 INVALID_TOKEN.
        self.session = _FakeSession([None])
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
        ):
            res_missing = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json=payload,
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(res_missing.status_code, 401)
        self.assertEqual(res_missing.json()["error"]["code"], "INVALID_TOKEN")
        update_mock.assert_not_awaited()

    async def test_admin_can_update_rider_location(self) -> None:
        self.session = _FakeSession([UserRole.ADMIN, self.rider])
        update_mock = AsyncMock(return_value=1735100000.0)
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.admin_tok}"},
            )
        self.assertEqual(res.status_code, 200)
        self.session.commit.assert_awaited_once()

    async def test_redis_failure_rolls_back_db_and_restores_previous_location(self) -> None:
        prev_lat, prev_lng, prev_ts = (
            self.rider.last_lat,
            self.rider.last_lng,
            self.rider.last_seen_at,
        )
        update_mock = AsyncMock(side_effect=RedisUnavailableError())
        restore_mock = AsyncMock(return_value=False)
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
            patch("app.modules.riders.service.restore_rider_location_if_matches", restore_mock),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                content=json.dumps({"lat": 12.9716, "lng": 77.5946}),
                headers={
                    "Authorization": f"Bearer {self.rider_tok}",
                    "content-type": "application/json",
                },
            )
        self.assertEqual(res.status_code, 503)
        self.assertEqual(res.json()["error"]["code"], "REDIS_UNAVAILABLE")
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()
        update_mock.assert_awaited_once()
        attempted_ts = update_mock.await_args.kwargs["timestamp"]
        restore_mock.assert_awaited_once_with(
            self.redis_client,
            self.rider_id,
            attempted_ts,
            prev_lat=prev_lat,
            prev_lng=prev_lng,
            prev_timestamp=prev_ts,
        )

    async def test_db_commit_failure_restores_previous_redis_location(self) -> None:
        prev_lat, prev_lng, prev_ts = (
            self.rider.last_lat,
            self.rider.last_lng,
            self.rider.last_seen_at,
        )
        self.session.commit = AsyncMock(side_effect=RuntimeError("pg commit secret"))
        update_mock = AsyncMock(return_value=1735100000.0)
        restore_mock = AsyncMock(return_value=True)
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
            patch("app.modules.riders.service.restore_rider_location_if_matches", restore_mock),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("pg commit secret", res.text)
        self.session.rollback.assert_awaited_once()
        attempted_ts = update_mock.await_args.kwargs["timestamp"]
        restore_mock.assert_awaited_once_with(
            self.redis_client,
            self.rider_id,
            attempted_ts,
            prev_lat=prev_lat,
            prev_lng=prev_lng,
            prev_timestamp=prev_ts,
        )

    async def test_db_commit_failure_removes_rider_without_prev_location(self) -> None:
        self.rider.last_lat = None
        self.rider.last_lng = None
        self.rider.last_seen_at = None
        self.session.commit = AsyncMock(side_effect=RuntimeError("pg commit secret"))
        update_mock = AsyncMock(return_value=1735100000.0)
        restore_mock = AsyncMock(return_value=True)
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.update_rider_location", update_mock),
            patch("app.modules.riders.service.restore_rider_location_if_matches", restore_mock),
        ):
            res = await self.client.post(
                f"/api/riders/{self.rider_id}/location",
                json={"lat": 12.9716, "lng": 77.5946},
                headers={"Authorization": f"Bearer {self.rider_tok}"},
            )
        self.assertEqual(res.status_code, 500)
        self.session.rollback.assert_awaited_once()
        attempted_ts = update_mock.await_args.kwargs["timestamp"]
        restore_mock.assert_awaited_once_with(
            self.redis_client,
            self.rider_id,
            attempted_ts,
            prev_lat=None,
            prev_lng=None,
            prev_timestamp=None,
        )


if __name__ == "__main__":
    unittest.main()
