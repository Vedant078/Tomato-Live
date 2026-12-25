"""Unit tests for the FastAPI app factory, health probes, outer middleware, and lifespan."""

from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from fastapi import FastAPI

from app.core.logging import RequestIDMiddleware
from app.main import app as module_app
from app.main import create_app, lifespan
from app.redis_client.client import RedisUnavailableError


def _healthy_pg_engine() -> MagicMock:
    conn = AsyncMock()
    conn.execute = AsyncMock(return_value=MagicMock())
    conn_cm = AsyncMock()
    conn_cm.__aenter__.return_value = conn
    conn_cm.__aexit__.return_value = False
    mock_engine = MagicMock()
    mock_engine.connect = MagicMock(return_value=conn_cm)
    return mock_engine


def _failing_pg_engine(message: str = "postgresql://user:secret@host/db down") -> MagicMock:
    conn_cm = AsyncMock()
    conn_cm.__aenter__.side_effect = RuntimeError(message)
    conn_cm.__aexit__.return_value = False
    mock_engine = MagicMock()
    mock_engine.connect = MagicMock(return_value=conn_cm)
    return mock_engine


class TestFastAPIAppAndHealth(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.fastapi_app = create_app()
        self.wrapped_app = RequestIDMiddleware(self.fastapi_app)
        transport = httpx.ASGITransport(app=self.wrapped_app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    def test_create_app_and_module_wrapper(self) -> None:
        self.assertIsInstance(self.fastapi_app, FastAPI)
        self.assertEqual(self.fastapi_app.title, "Tomato Live API")
        self.assertEqual(self.fastapi_app.version, "0.1.0")
        self.assertIsInstance(module_app, RequestIDMiddleware)

    async def test_liveness_returns_200_with_request_id(self) -> None:
        res = await self.client.get("/health/live", headers={"X-Request-ID": "live-req-1"})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json(), {"status": "alive"})
        self.assertEqual(res.headers.get("x-request-id"), "live-req-1")

    async def test_readiness_200_when_both_dependencies_healthy(self) -> None:
        with (
            patch("app.modules.health.router.engine", _healthy_pg_engine()),
            patch("app.modules.health.router.ping_redis", AsyncMock(return_value=True)),
        ):
            res = await self.client.get("/health/ready", headers={"X-Request-ID": "ready-ok"})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(
            res.json(),
            {
                "status": "ready",
                "dependencies": {"postgres": "healthy", "redis": "healthy"},
            },
        )
        self.assertEqual(res.headers.get("x-request-id"), "ready-ok")

    async def test_readiness_503_when_postgres_unavailable(self) -> None:
        with (
            patch("app.modules.health.router.engine", _failing_pg_engine("db-secret-pass")),
            patch("app.modules.health.router.ping_redis", AsyncMock(return_value=True)),
        ):
            res = await self.client.get("/health/ready")
        self.assertEqual(res.status_code, 503)
        self.assertEqual(
            res.json(),
            {
                "status": "not_ready",
                "dependencies": {"postgres": "unhealthy", "redis": "healthy"},
            },
        )
        self.assertNotIn("db-secret-pass", res.text)
        self.assertNotIn("postgresql://", res.text)

    async def test_readiness_503_when_redis_unavailable(self) -> None:
        with (
            patch("app.modules.health.router.engine", _healthy_pg_engine()),
            patch(
                "app.modules.health.router.ping_redis",
                AsyncMock(side_effect=RedisUnavailableError()),
            ),
        ):
            res = await self.client.get("/health/ready")
        self.assertEqual(res.status_code, 503)
        self.assertEqual(
            res.json(),
            {
                "status": "not_ready",
                "dependencies": {"postgres": "healthy", "redis": "unhealthy"},
            },
        )

    async def test_readiness_503_when_both_dependencies_fail(self) -> None:
        with (
            patch("app.modules.health.router.engine", _failing_pg_engine("secret-db-err")),
            patch(
                "app.modules.health.router.ping_redis",
                AsyncMock(side_effect=RuntimeError("redis://:secret-redis@host:6379")),
            ),
        ):
            res = await self.client.get("/health/ready")
        self.assertEqual(res.status_code, 503)
        self.assertEqual(
            res.json(),
            {
                "status": "not_ready",
                "dependencies": {"postgres": "unhealthy", "redis": "unhealthy"},
            },
        )
        self.assertNotIn("secret-db-err", res.text)
        self.assertNotIn("secret-redis", res.text)

    async def test_framework_404_and_405_follow_unified_error_format(self) -> None:
        res_404 = await self.client.get("/does-not-exist", headers={"X-Request-ID": "req-404"})
        self.assertEqual(res_404.status_code, 404)
        self.assertEqual(
            res_404.json(),
            {
                "error": {
                    "code": "NOT_FOUND",
                    "message": "Not Found",
                    "details": None,
                    "request_id": "req-404",
                }
            },
        )
        self.assertEqual(res_404.headers.get("x-request-id"), "req-404")

        res_405 = await self.client.post("/health/live", headers={"X-Request-ID": "req-405"})
        self.assertEqual(res_405.status_code, 405)
        self.assertEqual(
            res_405.json(),
            {
                "error": {
                    "code": "METHOD_NOT_ALLOWED",
                    "message": "Method Not Allowed",
                    "details": None,
                    "request_id": "req-405",
                }
            },
        )
        self.assertEqual(res_405.headers.get("x-request-id"), "req-405")
        self.assertIn("GET", res_405.headers.get("allow", ""))

    async def test_unexpected_500_preserves_request_id(self) -> None:
        @self.fastapi_app.get("/_test-boom")
        async def _boom() -> None:
            raise RuntimeError("internal-secret-failure")

        res = await self.client.get("/_test-boom", headers={"X-Request-ID": "req-500-outer"})
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.headers.get("x-request-id"), "req-500-outer")
        self.assertEqual(
            res.json(),
            {
                "error": {
                    "code": "INTERNAL_SERVER_ERROR",
                    "message": "An unexpected error occurred",
                    "details": None,
                    "request_id": "req-500-outer",
                }
            },
        )
        self.assertNotIn("internal-secret-failure", res.text)


class TestLifespanCleanup(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_closes_redis_and_disposes_engine(self) -> None:
        close_redis = AsyncMock(return_value=None)
        dispose_engine = AsyncMock(return_value=None)
        mock_engine = MagicMock()
        mock_engine.dispose = dispose_engine
        app = create_app()

        with (
            patch("app.main.close_redis_client", close_redis),
            patch("app.main.engine", mock_engine),
            patch("app.main.configure_logging"),
        ):
            async with lifespan(app):
                close_redis.assert_not_awaited()
                dispose_engine.assert_not_awaited()

        close_redis.assert_awaited_once()
        dispose_engine.assert_awaited_once()

    async def test_engine_disposed_even_when_redis_close_fails(self) -> None:
        close_redis = AsyncMock(side_effect=RuntimeError("redis shutdown error"))
        dispose_engine = AsyncMock(return_value=None)
        mock_engine = MagicMock()
        mock_engine.dispose = dispose_engine
        app = create_app()

        with (
            patch("app.main.close_redis_client", close_redis),
            patch("app.main.engine", mock_engine),
            patch("app.main.configure_logging"),
        ):
            async with lifespan(app):
                pass

        close_redis.assert_awaited_once()
        dispose_engine.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
