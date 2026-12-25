"""Unit tests for POST /api/eval/actors, offsets, flag gating, and failure compensation."""

from __future__ import annotations

import logging
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx

from app.config import Settings
from app.core.security import AuthenticatedUser, UserRole, decode_access_token
from app.db.models import Actor, Restaurant, Rider
from app.db.session import get_db_session
from app.main import create_app
from app.modules.eval.service import compute_restaurant_coordinates
from app.redis_client.client import RedisUnavailableError, get_redis_client


def _make_settings(*, enable_eval_hooks: bool) -> Settings:
    return Settings(
        _env_file=None,
        enable_eval_hooks=enable_eval_hooks,
        jwt_secret="unit-test-jwt-secret-key-for-eval-actors",
    )


def _mock_session() -> AsyncMock:
    session = AsyncMock()
    session.added_objects = []  # type: ignore[attr-defined]

    def _add_all(objs: list[object]) -> None:
        session.added_objects.extend(objs)  # type: ignore[attr-defined]

    session.add_all = MagicMock(side_effect=_add_all)
    session.flush = AsyncMock(return_value=None)
    session.commit = AsyncMock(return_value=None)
    session.rollback = AsyncMock(return_value=None)
    return session


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class TestEvalRestaurantOffsets(unittest.TestCase):
    def test_deterministic_small_offsets_around_near(self) -> None:
        first = compute_restaurant_coordinates(12.9716, 77.5946, 0)
        self.assertEqual(first, (12.9716, 77.5946))

        second_a = compute_restaurant_coordinates(12.9716, 77.5946, 1)
        second_b = compute_restaurant_coordinates(12.9716, 77.5946, 1)
        self.assertEqual(second_a, second_b)
        self.assertNotEqual(second_a, first)
        self.assertAlmostEqual(second_a[0] - first[0], 0.001, places=6)

        # Boundary flip keeps coordinates valid for Redis GEO.
        edge = compute_restaurant_coordinates(85.05112878, 77.5946, 1)
        self.assertLessEqual(edge[0], 85.05112878)
        self.assertGreaterEqual(edge[0], -85.05112878)


class TestEvalActorsEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.fastapi_app = create_app()
        self.session = _mock_session()
        self.redis_client = MagicMock()

        async def _override_db():
            yield self.session

        self.fastapi_app.dependency_overrides[get_db_session] = _override_db
        self.fastapi_app.dependency_overrides[get_redis_client] = lambda: self.redis_client

        transport = httpx.ASGITransport(app=self.fastapi_app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.fastapi_app.dependency_overrides.clear()

    async def test_disabled_when_flag_is_false(self) -> None:
        with patch(
            "app.modules.eval.router.get_settings",
            return_value=_make_settings(enable_eval_hooks=False),
        ):
            res = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": 1,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        self.assertEqual(res.status_code, 404)
        self.assertEqual(res.json()["error"]["code"], "NOT_FOUND")
        self.session.commit.assert_not_awaited()
        self.assertEqual(self.session.added_objects, [])  # type: ignore[attr-defined]

    async def test_enabled_creates_exact_contract_and_seeds_redis(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        update_mock = AsyncMock(return_value=1735000000.0)
        handler = _CaptureHandler()
        service_logger = logging.getLogger("app.modules.eval.service")
        service_logger.addHandler(handler)
        try:
            with (
                patch("app.modules.eval.router.get_settings", return_value=settings),
                patch("app.core.security.get_settings", return_value=settings),
                patch("app.modules.eval.service.update_rider_location", update_mock),
            ):
                res = await self.client.post(
                    "/api/eval/actors",
                    json={
                        "riders": 2,
                        "restaurants": 2,
                        "customers": 3,
                        "near": {"lat": 12.9716, "lng": 77.5946},
                        "rider_capacity": 3,
                    },
                )
        finally:
            service_logger.removeHandler(handler)

        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(set(body.keys()), {"riders", "restaurants", "customers"})
        self.assertEqual(len(body["riders"]), 2)
        self.assertEqual(len(body["restaurants"]), 2)
        self.assertEqual(len(body["customers"]), 3)

        # Verify exact response keys & JWT claims.
        for item in body["riders"]:
            self.assertEqual(set(item.keys()), {"id", "token", "capacity"})
            self.assertEqual(item["capacity"], 3)
            identity = decode_access_token(item["token"], settings=settings)
            self.assertEqual(identity, AuthenticatedUser(user_id=item["id"], role=UserRole.RIDER))
        for item in body["restaurants"]:
            self.assertEqual(set(item.keys()), {"id", "token"})
            identity = decode_access_token(item["token"], settings=settings)
            self.assertEqual(
                identity, AuthenticatedUser(user_id=item["id"], role=UserRole.RESTAURANT)
            )
        for item in body["customers"]:
            self.assertEqual(set(item.keys()), {"id", "token"})
            identity = decode_access_token(item["token"], settings=settings)
            self.assertEqual(
                identity, AuthenticatedUser(user_id=item["id"], role=UserRole.CUSTOMER)
            )

        # Verify ORM rows and DB <-> Redis coordinate consistency.
        added = self.session.added_objects  # type: ignore[attr-defined]
        actors = [obj for obj in added if isinstance(obj, Actor)]
        restaurants = [obj for obj in added if isinstance(obj, Restaurant)]
        riders = [obj for obj in added if isinstance(obj, Rider)]
        self.assertEqual(len(actors), 7)
        self.assertEqual(len(restaurants), 2)
        self.assertEqual(len(riders), 2)
        self.assertEqual(restaurants[0].lat, 12.9716)
        self.assertEqual(restaurants[0].lng, 77.5946)
        self.assertNotEqual((restaurants[1].lat, restaurants[1].lng), (12.9716, 77.5946))

        for rider in riders:
            self.assertTrue(rider.is_online)
            self.assertEqual(rider.capacity, 3)
            self.assertEqual(rider.active_order_count, 0)
            self.assertEqual(rider.last_lat, 12.9716)
            self.assertEqual(rider.last_lng, 77.5946)
            self.assertIsNotNone(rider.last_seen_at)

        self.assertEqual(update_mock.await_count, 2)
        for call, rider in zip(update_mock.await_args_list, riders, strict=True):
            self.assertEqual(call.args[1], rider.id)
            self.assertEqual(call.args[2], rider.last_lat)
            self.assertEqual(call.args[3], rider.last_lng)
            self.assertEqual(call.kwargs["timestamp"], rider.last_seen_at)

        self.session.commit.assert_awaited_once()
        self.session.rollback.assert_not_awaited()

        # Ensure tokens do not appear in emitted logs.
        rendered_logs = " ".join(
            f"{rec.getMessage()} {rec.__dict__}" for rec in handler.records
        )
        for group in ("riders", "restaurants", "customers"):
            for item in body[group]:
                self.assertNotIn(item["token"], rendered_logs)

    async def test_invalid_coordinates_rejected_before_db_and_redis(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        update_mock = AsyncMock()
        for lat, lng in ((85.1, 77.5), (-90.0, 77.5), (12.9, 181.0)):
            with (
                patch("app.modules.eval.router.get_settings", return_value=settings),
                patch("app.modules.eval.service.update_rider_location", update_mock),
            ):
                res = await self.client.post(
                    "/api/eval/actors",
                    json={
                        "riders": 1,
                        "restaurants": 1,
                        "customers": 1,
                        "near": {"lat": lat, "lng": lng},
                        "rider_capacity": 2,
                    },
                )
            self.assertEqual(res.status_code, 422)
            self.assertEqual(res.json()["error"]["code"], "VALIDATION_ERROR")

        self.session.commit.assert_not_awaited()
        update_mock.assert_not_awaited()

    async def test_boolean_coordinates_rejected_before_db_and_redis(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        update_mock = AsyncMock()
        for lat, lng in ((True, 77.5946), (12.9716, False)):
            with (
                patch("app.modules.eval.router.get_settings", return_value=settings),
                patch("app.modules.eval.service.update_rider_location", update_mock),
            ):
                res = await self.client.post(
                    "/api/eval/actors",
                    json={
                        "riders": 1,
                        "restaurants": 1,
                        "customers": 1,
                        "near": {"lat": lat, "lng": lng},
                        "rider_capacity": 2,
                    },
                )
            self.assertEqual(res.status_code, 422)
            self.assertEqual(res.json()["error"]["code"], "VALIDATION_ERROR")

        self.assertEqual(self.session.added_objects, [])  # type: ignore[attr-defined]
        self.session.flush.assert_not_awaited()
        self.session.commit.assert_not_awaited()
        update_mock.assert_not_awaited()

    async def test_integer_coordinates_still_accepted(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        update_mock = AsyncMock(return_value=1735000000.0)
        with (
            patch("app.modules.eval.router.get_settings", return_value=settings),
            patch("app.core.security.get_settings", return_value=settings),
            patch("app.modules.eval.service.update_rider_location", update_mock),
        ):
            res = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": 1,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12, "lng": 77},
                    "rider_capacity": 2,
                },
            )
        self.assertEqual(res.status_code, 200)
        self.assertEqual(update_mock.await_args.args[2], 12.0)
        self.assertEqual(update_mock.await_args.args[3], 77.0)

    async def test_redis_failure_rolls_back_db_and_compensates_all_riders(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        update_mock = AsyncMock(side_effect=[1735000000.0, RedisUnavailableError()])
        remove_mock = AsyncMock(return_value=True)

        with (
            patch("app.modules.eval.router.get_settings", return_value=settings),
            patch("app.core.security.get_settings", return_value=settings),
            patch("app.modules.eval.service.update_rider_location", update_mock),
            patch("app.modules.eval.service.remove_rider_location", remove_mock),
        ):
            res = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )

        self.assertEqual(res.status_code, 503)
        self.assertEqual(res.json()["error"]["code"], "REDIS_UNAVAILABLE")
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()
        # Treat the failed second Redis write as ambiguous and compensate ALL generated rider IDs.
        generated_rider_ids = {
            obj.id
            for obj in self.session.added_objects  # type: ignore[attr-defined]
            if isinstance(obj, Rider)
        }
        compensated_rider_ids = {call.args[1] for call in remove_mock.await_args_list}
        self.assertEqual(len(generated_rider_ids), 2)
        self.assertEqual(remove_mock.await_count, 2)
        self.assertEqual(compensated_rider_ids, generated_rider_ids)

    async def test_db_commit_failure_rolls_back_and_compensates_all_riders(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        self.session.commit = AsyncMock(side_effect=RuntimeError("db commit failed secret"))
        update_mock = AsyncMock(return_value=1735000000.0)
        remove_mock = AsyncMock(return_value=True)

        with (
            patch("app.modules.eval.router.get_settings", return_value=settings),
            patch("app.core.security.get_settings", return_value=settings),
            patch("app.modules.eval.service.update_rider_location", update_mock),
            patch("app.modules.eval.service.remove_rider_location", remove_mock),
        ):
            res = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": 2,
                    "restaurants": 1,
                    "customers": 1,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("db commit failed secret", res.text)
        self.session.rollback.assert_awaited_once()
        generated_rider_ids = {
            obj.id
            for obj in self.session.added_objects  # type: ignore[attr-defined]
            if isinstance(obj, Rider)
        }
        compensated_rider_ids = {call.args[1] for call in remove_mock.await_args_list}
        self.assertEqual(remove_mock.await_count, 2)
        self.assertEqual(compensated_rider_ids, generated_rider_ids)

    async def test_rollback_failure_still_compensates_all_riders_and_preserves_error(self) -> None:
        settings = _make_settings(enable_eval_hooks=True)
        self.session.rollback = AsyncMock(side_effect=RuntimeError("rollback secret error"))
        update_mock = AsyncMock(side_effect=[1735000000.0, RedisUnavailableError()])
        remove_mock = AsyncMock(return_value=True)
        handler = _CaptureHandler()
        service_logger = logging.getLogger("app.modules.eval.service")
        service_logger.addHandler(handler)
        try:
            with (
                patch("app.modules.eval.router.get_settings", return_value=settings),
                patch("app.core.security.get_settings", return_value=settings),
                patch("app.modules.eval.service.update_rider_location", update_mock),
                patch("app.modules.eval.service.remove_rider_location", remove_mock),
            ):
                res = await self.client.post(
                    "/api/eval/actors",
                    json={
                        "riders": 2,
                        "restaurants": 1,
                        "customers": 1,
                        "near": {"lat": 12.9716, "lng": 77.5946},
                        "rider_capacity": 2,
                    },
                )
        finally:
            service_logger.removeHandler(handler)

        # Original RedisUnavailableError is preserved, not masked by rollback error.
        self.assertEqual(res.status_code, 503)
        self.assertEqual(res.json()["error"]["code"], "REDIS_UNAVAILABLE")
        self.assertNotIn("rollback secret error", res.text)
        self.session.rollback.assert_awaited_once()
        self.session.commit.assert_not_awaited()
        generated_rider_ids = {
            obj.id
            for obj in self.session.added_objects  # type: ignore[attr-defined]
            if isinstance(obj, Rider)
        }
        compensated_rider_ids = {call.args[1] for call in remove_mock.await_args_list}
        self.assertEqual(remove_mock.await_count, 2)
        self.assertEqual(compensated_rider_ids, generated_rider_ids)

        rendered_logs = " ".join(
            f"{rec.getMessage()} {rec.__dict__}" for rec in handler.records
        )
        self.assertNotIn("rollback secret error", rendered_logs)


if __name__ == "__main__":
    unittest.main()
