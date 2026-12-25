"""Unit tests for POST /api/orders schemas, Decimal accounting, auth, and idempotency."""

from __future__ import annotations

import json
import unittest
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.core.security import UserRole, create_access_token
from app.db.models import IdempotencyKey, Order, OrderEvent, OrderStatus, PaymentStatus, Restaurant
from app.db.session import get_db_session
from app.main import create_app
from app.modules.orders.schemas import CreateOrderRequest, format_decimal, parse_money_decimal
from app.modules.orders.service import compute_request_hash


def _make_settings() -> Settings:
    return Settings(
        _env_file=None,
        jwt_secret="unit-test-jwt-secret-key-for-orders-m1",
    )


def _scalar_result(value: object) -> MagicMock:
    result = MagicMock()
    result.scalar_one_or_none.return_value = value
    return result


class _FakeAsyncSession:
    def __init__(self, execute_results: list[object]) -> None:
        self._results = list(execute_results)
        self.added: list[object] = []
        self.flush = AsyncMock(side_effect=self._on_flush)
        self.commit = AsyncMock(return_value=None)
        self.rollback = AsyncMock(return_value=None)

    async def _on_flush(self) -> None:
        for obj in self.added:
            if isinstance(obj, Order) and obj.created_at is None:
                obj.created_at = datetime(2026, 12, 25, 9, 0, 0, tzinfo=UTC)

    async def execute(self, _stmt: object) -> MagicMock:
        return _scalar_result(self._results.pop(0))

    def add(self, obj: object) -> None:
        self.added.append(obj)


class TestOrderSchemasAndDecimal(unittest.TestCase):
    def test_parse_money_rejects_float_bool_non_positive_and_extra_precision(self) -> None:
        for bad in (
            19.99,
            True,
            False,
            0,
            -5,
            "0.00",
            "-1.25",
            "10.999",
            "1e-5",
            "1e30",
            "100000000.00",
            "NaN",
            "Infinity",
            "",
            "abc",
        ):
            with self.assertRaises(ValueError, msg=f"Should reject {bad!r}"):
                parse_money_decimal(bad)

        self.assertEqual(parse_money_decimal("19.9"), Decimal("19.90"))
        self.assertEqual(parse_money_decimal(250), Decimal("250.00"))
        self.assertEqual(format_decimal(Decimal("19.9")), "19.90")

    def test_forbids_lifecycle_fields_and_invalid_items(self) -> None:
        rid = str(uuid.uuid4())
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {"restaurant_id": rid, "total": "100.00", "status": "ACCEPTED"}
            )
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {"restaurant_id": rid, "total": "100.00", "payment_status": "SUCCEEDED"}
            )
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate({"restaurant_id": rid})
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {
                    "restaurant_id": rid,
                    "items": [{"name": "Dosa", "price": "100.00", "quantity": 0}],
                }
            )
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {
                    "restaurant_id": rid,
                    "items": [{"name": "Dosa", "price": "100.00", "quantity": True}],
                }
            )
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {
                    "restaurant_id": rid,
                    "items": [{"name": "Dosa", "price": "100.00", "quantity": 1001}],
                }
            )
        with self.assertRaises(PydanticValidationError):
            CreateOrderRequest.model_validate(
                {
                    "restaurant_id": rid,
                    "items": [{"name": "Dosa", "price": "100.00", "quantity": -1}],
                }
            )

    def test_request_hash_is_deterministic_across_money_formatting(self) -> None:
        rid = str(uuid.uuid4())
        r1 = CreateOrderRequest.model_validate(
            {"restaurant_id": rid, "items": [{"name": "Tea", "price": 15, "quantity": 2}]}
        )
        r2 = CreateOrderRequest.model_validate(
            {"restaurant_id": rid, "items": [{"quantity": 2, "price": "15.00", "name": "Tea"}]}
        )
        r3 = CreateOrderRequest.model_validate(
            {"restaurant_id": rid, "items": [{"name": "Tea", "price": "15.0", "quantity": 2}]}
        )
        r_diff_qty = CreateOrderRequest.model_validate(
            {"restaurant_id": rid, "items": [{"name": "Tea", "price": "15.00", "quantity": 3}]}
        )
        r_diff_total = CreateOrderRequest.model_validate(
            {
                "restaurant_id": rid,
                "items": [{"name": "Tea", "price": "15.00", "quantity": 2}],
                "total": "30.00",
            }
        )
        self.assertEqual(compute_request_hash(r1), compute_request_hash(r2))
        self.assertEqual(compute_request_hash(r1), compute_request_hash(r3))
        self.assertNotEqual(compute_request_hash(r1), compute_request_hash(r_diff_qty))
        self.assertNotEqual(compute_request_hash(r1), compute_request_hash(r_diff_total))


class TestCreateOrderEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = _make_settings()
        self.customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        self.restaurant = Restaurant(
            id=self.restaurant_id,
            name="Spice Hub",
            lat=12.9716,
            lng=77.5946,
        )
        self.customer_token = create_access_token(
            str(self.customer_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.rider_token = create_access_token(
            str(uuid.uuid4()), UserRole.RIDER, settings=self.settings
        )
        self.rest_token = create_access_token(
            str(uuid.uuid4()), UserRole.RESTAURANT, settings=self.settings
        )
        self.app = create_app()
        self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, self.restaurant])

        async def _override_db():
            yield self.session

        self.app.dependency_overrides[get_db_session] = _override_db
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()

    def _headers(self, token: str, key: str | None = "idem-1") -> dict[str, str]:
        headers = {"Authorization": f"Bearer {token}", "content-type": "application/json"}
        if key is not None:
            headers["Idempotency-Key"] = key
        return headers

    async def test_successful_order_creation_with_exact_decimal_json_numbers(self) -> None:
        raw_body = json.dumps(
            {
                "restaurant_id": str(self.restaurant_id),
                "items": [
                    {"name": "Masala Dosa", "price": 0.1, "quantity": 1},
                    {"name": "Chai", "price": 0.2, "quantity": 1},
                ],
                "total": 0.3,
                "delivery_location": {"lat": 12.975, "lng": 77.599},
            }
        ).encode("utf-8")

        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                "/api/orders",
                content=raw_body,
                headers=self._headers(self.customer_token, "key-decimal"),
            )

        self.assertEqual(res.status_code, 201)
        body = res.json()
        self.assertEqual(body["status"], "PLACED")
        self.assertEqual(body["payment_status"], "PENDING")
        # 0.1 + 0.2 must be EXACT "0.30" (not 0.30000000000000004).
        self.assertEqual(body["total"], "0.30")
        self.assertIsInstance(body["total"], str)
        self.assertEqual(body["items"][0]["unit_price"], "0.10")
        self.assertEqual(body["items"][0]["line_total"], "0.10")
        self.assertEqual(body["items"][1]["unit_price"], "0.20")
        self.assertEqual(body["customer_id"], str(self.customer_id))
        self.assertEqual(body["restaurant_id"], str(self.restaurant_id))

        orders = [o for o in self.session.added if isinstance(o, Order)]
        events = [o for o in self.session.added if isinstance(o, OrderEvent)]
        idem_rows = [o for o in self.session.added if isinstance(o, IdempotencyKey)]
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0].total, Decimal("0.30"))
        self.assertEqual(orders[0].status, OrderStatus.PLACED)
        self.assertEqual(orders[0].payment_status, PaymentStatus.PENDING)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_type, "order.created")
        self.assertEqual(events[0].to_status, OrderStatus.PLACED)
        self.assertEqual(len(idem_rows), 1)
        self.assertEqual(idem_rows[0].actor_id, self.customer_id)
        self.assertEqual(idem_rows[0].key, "key-decimal")
        self.session.commit.assert_awaited_once()

    async def test_customer_only_authorization_and_missing_idempotency_key(self) -> None:
        payload = {"restaurant_id": str(self.restaurant_id), "total": "100.00"}
        with patch("app.core.security.get_settings", return_value=self.settings):
            res_unauth = await self.client.post("/api/orders", json=payload)
            res_rider = await self.client.post(
                "/api/orders", json=payload, headers=self._headers(self.rider_token)
            )
            res_rest = await self.client.post(
                "/api/orders", json=payload, headers=self._headers(self.rest_token)
            )
            res_missing_key = await self.client.post(
                "/api/orders", json=payload, headers=self._headers(self.customer_token, key=None)
            )

        self.assertEqual(res_unauth.status_code, 401)
        self.assertEqual(res_rider.status_code, 403)
        self.assertEqual(res_rest.status_code, 403)
        self.assertEqual(res_missing_key.status_code, 400)
        self.assertEqual(res_missing_key.json()["error"]["code"], "MISSING_IDEMPOTENCY_KEY")
        self.session.commit.assert_not_awaited()

    async def test_restaurant_not_found_and_total_mismatch(self) -> None:
        self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, None])
        with patch("app.core.security.get_settings", return_value=self.settings):
            res_404 = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(uuid.uuid4()), "total": "50.00"}),
                headers=self._headers(self.customer_token),
            )
        self.assertEqual(res_404.status_code, 404)
        self.assertEqual(res_404.json()["error"]["code"], "RESTAURANT_NOT_FOUND")

        self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, self.restaurant])
        with patch("app.core.security.get_settings", return_value=self.settings):
            res_mismatch = await self.client.post(
                "/api/orders",
                content=json.dumps(
                    {
                        "restaurant_id": str(self.restaurant_id),
                        "items": [{"name": "Idli", "price": "40.00", "quantity": 2}],
                        "total": "79.99",
                    }
                ),
                headers=self._headers(self.customer_token),
            )
        self.assertEqual(res_mismatch.status_code, 422)
        self.assertEqual(res_mismatch.json()["error"]["code"], "ORDER_TOTAL_MISMATCH")
        self.session.commit.assert_not_awaited()

    async def test_nonexistent_or_wrong_role_customer_returns_401(self) -> None:
        for actor_role in (None, UserRole.RIDER):
            self.session = _FakeAsyncSession([None, actor_role])
            with patch("app.core.security.get_settings", return_value=self.settings):
                res = await self.client.post(
                    "/api/orders",
                    content=json.dumps(
                        {"restaurant_id": str(self.restaurant_id), "total": "50.00"}
                    ),
                    headers=self._headers(self.customer_token, f"cust-check-{actor_role}"),
                )
            self.assertEqual(res.status_code, 401)
            self.assertEqual(res.json()["error"]["code"], "INVALID_TOKEN")
            self.assertEqual(self.session.added, [])
            self.session.commit.assert_not_awaited()

    async def test_integrity_error_race_returns_committed_response_or_409(self) -> None:
        req = CreateOrderRequest.model_validate(
            {"restaurant_id": str(self.restaurant_id), "total": "120.00"}
        )
        stored_body = {"id": str(uuid.uuid4()), "status": "PLACED", "total": "120.00"}
        existing_row = IdempotencyKey(
            actor_id=self.customer_id,
            key="race-key",
            request_hash=compute_request_hash(req),
            status_code=201,
            response_body=stored_body,
            order_id=uuid.UUID(stored_body["id"]),
        )
        class _PgUniqueOrig(Exception):
            sqlstate = "23505"
            constraint_name = "pk_idempotency_keys"

        self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, self.restaurant, existing_row])
        self.session.commit = AsyncMock(side_effect=IntegrityError("dup", {}, _PgUniqueOrig("dup")))

        with patch("app.core.security.get_settings", return_value=self.settings):
            res_same = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "120.00"}),
                headers=self._headers(self.customer_token, "race-key"),
            )
        self.assertEqual(res_same.status_code, 201)
        self.assertEqual(res_same.json(), stored_body)
        self.session.rollback.assert_awaited_once()

        # Different payload with same committed key -> 409 Conflict.
        self.session = _FakeAsyncSession([existing_row])
        with patch("app.core.security.get_settings", return_value=self.settings):
            res_diff = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "999.00"}),
                headers=self._headers(self.customer_token, "race-key"),
            )
        self.assertEqual(res_diff.status_code, 409)
        self.assertEqual(res_diff.json()["error"]["code"], "IDEMPOTENCY_KEY_CONFLICT")

    async def test_unrelated_integrity_error_not_treated_as_idempotency_race(self) -> None:
        class _PgFkOrig(Exception):
            sqlstate = "23503"
            constraint_name = "fk_orders_customer_id_actors"

        self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, self.restaurant])
        self.session.commit = AsyncMock(side_effect=IntegrityError("fk", {}, _PgFkOrig("fk")))
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "50.00"}),
                headers=self._headers(self.customer_token, "fk-key"),
            )
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.session.rollback.assert_awaited_once()

    async def test_invalid_json_boolean_money_and_overflow_rejected(self) -> None:
        bad_bodies = [
            (b"", 400, "INVALID_JSON"),
            (b"{not-json", 400, "INVALID_JSON"),
            (
                b'{"restaurant_id":"' + str(self.restaurant_id).encode() + b'","total":NaN}',
                400,
                "INVALID_JSON",
            ),
            (
                b'{"restaurant_id":"' + str(self.restaurant_id).encode() + b'","total":Infinity}',
                400,
                "INVALID_JSON",
            ),
            (b"[]", 422, "VALIDATION_ERROR"),
            (
                json.dumps({"restaurant_id": str(self.restaurant_id), "total": True}).encode(),
                422,
                "VALIDATION_ERROR",
            ),
            (
                json.dumps(
                    {
                        "restaurant_id": str(self.restaurant_id),
                        "items": [{"name": "Gold Dish", "price": False, "quantity": 1}],
                    }
                ).encode(),
                422,
                "VALIDATION_ERROR",
            ),
            (
                json.dumps(
                    {
                        "restaurant_id": str(self.restaurant_id),
                        "items": [{"name": "Huge", "price": "99999999.99", "quantity": 2}],
                    }
                ).encode(),
                422,
                "ORDER_TOTAL_OUT_OF_RANGE",
            ),
        ]
        for body_bytes, expected_status, expected_code in bad_bodies:
            self.session = _FakeAsyncSession([None, UserRole.CUSTOMER, self.restaurant])
            with patch("app.core.security.get_settings", return_value=self.settings):
                res = await self.client.post(
                    "/api/orders",
                    content=body_bytes,
                    headers=self._headers(self.customer_token, f"bad-{uuid.uuid4().hex}"),
                )
            self.assertEqual(res.status_code, expected_status, msg=f"Body: {body_bytes!r}")
            self.assertEqual(res.json()["error"]["code"], expected_code)
            self.session.commit.assert_not_awaited()

    async def test_malformed_customer_uuid_in_jwt_returns_401(self) -> None:
        bad_sub_token = create_access_token(
            "not-a-valid-uuid", UserRole.CUSTOMER, settings=self.settings
        )
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "25.00"}),
                headers=self._headers(bad_sub_token, "bad-sub-key"),
            )
        self.assertEqual(res.status_code, 401)
        self.assertEqual(res.json()["error"]["code"], "INVALID_TOKEN")
        self.session.commit.assert_not_awaited()

    async def test_commit_failure_rolls_back_and_hides_internal_details(self) -> None:
        self.session.commit = AsyncMock(side_effect=RuntimeError("pg password leaked"))
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "50.00"}),
                headers=self._headers(self.customer_token, "fail-key"),
            )
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("pg password leaked", res.text)
        self.session.rollback.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
