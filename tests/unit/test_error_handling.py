"""Focused unit tests for the unified exception hierarchy and error handlers."""

from __future__ import annotations

import logging
import unittest
from typing import Any

import httpx
from fastapi import FastAPI
from pydantic import BaseModel

from app.core.error_handlers import register_exception_handlers
from app.core.exceptions import (
    ConflictError,
    ForbiddenError,
    NotFoundError,
    UnauthorizedError,
    ValidationError,
)
from app.core.logging import RequestIDMiddleware


class _SamplePayload(BaseModel):
    quantity: int
    secret_field: str


def _create_test_app() -> FastAPI:
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/not-found")
    async def raise_not_found() -> None:
        raise NotFoundError("Order not found", error_code="ORDER_NOT_FOUND")

    @app.get("/conflict")
    async def raise_conflict() -> None:
        raise ConflictError("Already assigned", error_code="ALREADY_ASSIGNED", details={"id": "1"})

    @app.get("/unauthorized")
    async def raise_unauthorized() -> None:
        raise UnauthorizedError()

    @app.get("/forbidden")
    async def raise_forbidden() -> None:
        raise ForbiddenError()

    @app.get("/semantic-validation")
    async def raise_validation() -> None:
        raise ValidationError("Invalid amount")

    @app.post("/validate")
    async def validate_body(payload: _SamplePayload) -> dict[str, Any]:
        return payload.model_dump()

    @app.get("/boom")
    async def raise_unexpected() -> None:
        raise RuntimeError("postgresql://admin:supersecret@db/prod SELECT * FROM secrets")

    return app


class _CaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class TestUnifiedErrorHandling(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.app = _create_test_app()
        # Wrap outside FastAPI so RequestIDMiddleware stays active during ServerErrorMiddleware.
        self.wrapped_app = RequestIDMiddleware(self.app)
        transport = httpx.ASGITransport(app=self.wrapped_app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_not_found_error(self) -> None:
        res = await self.client.get("/not-found", headers={"X-Request-ID": "req-404"})
        self.assertEqual(res.status_code, 404)
        self.assertEqual(
            res.json(),
            {
                "error": {
                    "code": "ORDER_NOT_FOUND",
                    "message": "Order not found",
                    "details": None,
                    "request_id": "req-404",
                }
            },
        )

    async def test_conflict_error(self) -> None:
        res = await self.client.get("/conflict", headers={"X-Request-ID": "req-409"})
        self.assertEqual(res.status_code, 409)
        self.assertEqual(
            res.json(),
            {
                "error": {
                    "code": "ALREADY_ASSIGNED",
                    "message": "Already assigned",
                    "details": {"id": "1"},
                    "request_id": "req-409",
                }
            },
        )

    async def test_other_app_exception_subclasses(self) -> None:
        res_401 = await self.client.get("/unauthorized", headers={"X-Request-ID": "req-401"})
        self.assertEqual(res_401.status_code, 401)
        self.assertEqual(res_401.json()["error"]["code"], "UNAUTHORIZED")
        self.assertEqual(res_401.json()["error"]["request_id"], "req-401")

        res_403 = await self.client.get("/forbidden", headers={"X-Request-ID": "req-403"})
        self.assertEqual(res_403.status_code, 403)
        self.assertEqual(res_403.json()["error"]["code"], "FORBIDDEN")
        self.assertEqual(res_403.json()["error"]["request_id"], "req-403")

        res_422 = await self.client.get("/semantic-validation", headers={"X-Request-ID": "req-v"})
        self.assertEqual(res_422.status_code, 422)
        self.assertEqual(res_422.json()["error"]["code"], "VALIDATION_ERROR")
        self.assertEqual(res_422.json()["error"]["request_id"], "req-v")

    async def test_request_validation_error_safe_details(self) -> None:
        res = await self.client.post(
            "/validate",
            headers={"X-Request-ID": "req-422"},
            json={"quantity": "not-an-int", "secret_field": "top-secret-password"},
        )
        self.assertEqual(res.status_code, 422)
        body = res.json()
        self.assertEqual(body["error"]["code"], "VALIDATION_ERROR")
        self.assertEqual(body["error"]["message"], "Request validation failed")
        self.assertEqual(body["error"]["request_id"], "req-422")
        self.assertIsInstance(body["error"]["details"], list)
        self.assertGreaterEqual(len(body["error"]["details"]), 1)
        self.assertEqual(body["error"]["details"][0]["field"], "body.quantity")
        self.assertIn("message", body["error"]["details"][0])
        self.assertIn("type", body["error"]["details"][0])
        self.assertNotIn("top-secret-password", res.text)
        self.assertNotIn("not-an-int", res.text)

    async def test_unexpected_exception_hides_internal_details_and_logs(self) -> None:
        handler = _CaptureHandler()
        error_logger = logging.getLogger("app.core.error_handlers")
        error_logger.addHandler(handler)
        try:
            res = await self.client.get("/boom", headers={"X-Request-ID": "req-500"})
        finally:
            error_logger.removeHandler(handler)

        self.assertEqual(res.status_code, 500)
        self.assertEqual(
            res.json(),
            {
                "error": {
                    "code": "INTERNAL_SERVER_ERROR",
                    "message": "An unexpected error occurred",
                    "details": None,
                    "request_id": "req-500",
                }
            },
        )
        self.assertNotIn("supersecret", res.text)
        self.assertNotIn("SELECT", res.text)
        self.assertNotIn("Traceback", res.text)
        self.assertEqual(len(handler.records), 1)
        self.assertEqual(handler.records[0].levelno, logging.ERROR)
        self.assertEqual(getattr(handler.records[0], "request_id", None), "req-500")
        self.assertIsNotNone(handler.records[0].exc_info)

    async def test_generated_request_id_included_when_header_missing(self) -> None:
        res = await self.client.get("/not-found")
        self.assertEqual(res.status_code, 404)
        header_id = res.headers.get("x-request-id")
        self.assertTrue(header_id)
        self.assertEqual(res.json()["error"]["request_id"], header_id)


if __name__ == "__main__":
    unittest.main()
