"""Unit tests for M2 payment webhook signature verification, parsing, and status rules."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
import unittest
import uuid
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.core.exceptions import UnauthorizedError
from app.db.models import Order, OrderEvent, OrderStatus, PaymentEvent, PaymentStatus
from app.db.session import get_db_session
from app.main import create_app
from app.modules.payments.schemas import PaymentWebhookPayload
from app.modules.payments.service import verify_webhook_signature

_TEST_SECRET = "unit-test-webhook-secret-key-m2"


def _make_settings() -> Settings:
    return Settings(
        _env_file=None,
        payment_webhook_secret=_TEST_SECRET,
        webhook_tolerance_seconds=300,
    )


def _sign(raw_body: bytes, *, timestamp: int | None = None, secret: str = _TEST_SECRET) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode("ascii") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


def _scalar_result(value: object) -> MagicMock:
    result = MagicMock()
    result.scalar_one_or_none.return_value = value
    return result


class _FakeAsyncSession:
    def __init__(self, execute_results: list[object]) -> None:
        self._results = list(execute_results)
        self.added: list[object] = []
        self.commit = AsyncMock(return_value=None)
        self.rollback = AsyncMock(return_value=None)

    async def execute(self, _stmt: object) -> MagicMock:
        return _scalar_result(self._results.pop(0))

    def add(self, obj: object) -> None:
        self.added.append(obj)


class TestWebhookSignatureVerification(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = _make_settings()
        self.raw_body = b'{"id":"evt_1","type":"payment.succeeded"}'

    def test_valid_signature_passes(self) -> None:
        now = 1735100000
        header = _sign(self.raw_body, timestamp=now - 10)
        self.assertEqual(
            verify_webhook_signature(self.raw_body, header, now=now, settings=self.settings),
            now - 10,
        )

    def test_missing_and_malformed_headers_rejected(self) -> None:
        now = 1735100000
        valid_hex = "a" * 64
        bad_headers = [
            None,
            "",
            "   ",
            "t=123",
            f"v1={valid_hex}",
            f"t=abc,v1={valid_hex}",
            f"t=-10,v1={valid_hex}",
            f"t=12.5,v1={valid_hex}",
            f"t={now},t={now},v1={valid_hex}",
            f"t={now},v1={valid_hex},v1={valid_hex}",
            f"t={now},v1={valid_hex},extra=foo",
            f"t={now},v1=not-hex",
            f"t={now},v1=abcd",
            "no_equals_here",
        ]
        for header in bad_headers:
            with self.assertRaises(UnauthorizedError, msg=f"Should reject {header!r}") as ctx:
                verify_webhook_signature(self.raw_body, header, now=now, settings=self.settings)
            self.assertNotIn(_TEST_SECRET, ctx.exception.message)

    def test_wrong_secret_and_tampered_body_rejected(self) -> None:
        now = 1735100000
        wrong_sig = _sign(self.raw_body, timestamp=now, secret="wrong-secret")
        with self.assertRaises(UnauthorizedError) as ctx:
            verify_webhook_signature(self.raw_body, wrong_sig, now=now, settings=self.settings)
        self.assertEqual(ctx.exception.error_code, "INVALID_WEBHOOK_SIGNATURE")

        good_sig = _sign(self.raw_body, timestamp=now)
        # Adding whitespace alters raw bytes and MUST break the signature.
        tampered = b'{"id": "evt_1","type":"payment.succeeded"}'
        with self.assertRaises(UnauthorizedError) as ctx_tampered:
            verify_webhook_signature(tampered, good_sig, now=now, settings=self.settings)
        self.assertEqual(ctx_tampered.exception.error_code, "INVALID_WEBHOOK_SIGNATURE")
        self.assertNotIn(good_sig, ctx_tampered.exception.message)

    def test_expired_past_and_future_timestamps_rejected(self) -> None:
        now = 1735100000
        for bad_ts in (now - 301, now + 301):
            header = _sign(self.raw_body, timestamp=bad_ts)
            with self.assertRaises(UnauthorizedError) as ctx:
                verify_webhook_signature(self.raw_body, header, now=now, settings=self.settings)
            self.assertEqual(ctx.exception.error_code, "WEBHOOK_TIMESTAMP_EXPIRED")


class TestPaymentWebhookSchemas(unittest.TestCase):
    def test_rejects_float_bool_invalid_money_and_event_type(self) -> None:
        oid = str(uuid.uuid4())
        bad_payloads = [
            {"id": " ", "type": "payment.succeeded", "data": {"order_id": oid, "amount": "10.00"}},
            {"id": "evt_1", "type": "payment.refunded", "data": {"order_id": oid, "amount": "10"}},
            {
                "id": "evt_1",
                "type": "payment.succeeded",
                "data": {"order_id": "bad", "amount": "1"},
            },
            {"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 10.5}},
            {"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": True}},
            {"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": "0"}},
            {"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": "-5"}},
            {
                "id": "evt_1",
                "type": "payment.succeeded",
                "data": {"order_id": oid, "amount": "10.999"},
            },
            {
                "id": "evt_1",
                "type": "payment.succeeded",
                "data": {"order_id": oid, "amount": "1e30"},
            },
        ]
        for payload in bad_payloads:
            with self.assertRaises(PydanticValidationError, msg=f"Should reject {payload!r}"):
                PaymentWebhookPayload.model_validate(payload)


class TestPaymentWebhookEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = _make_settings()
        self.order_id = uuid.uuid4()
        self.order = Order(
            id=self.order_id,
            customer_id=uuid.uuid4(),
            restaurant_id=uuid.uuid4(),
            status=OrderStatus.PLACED,
            payment_status=PaymentStatus.PENDING,
            total=Decimal("199.90"),
            items=[],
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            delivery_lat=12.975,
            delivery_lng=77.599,
        )
        self.app = create_app()
        self.session = _FakeAsyncSession([self.order, None])

        async def _override_db():
            yield self.session

        self.app.dependency_overrides[get_db_session] = _override_db
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()

    async def _post_signed(self, raw_body: bytes, *, signature: str | None = None):
        sig = _sign(raw_body) if signature is None else signature
        headers = {"content-type": "application/json", "X-Signature": sig}
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            return await self.client.post(
                "/api/payments/webhook", content=raw_body, headers=headers
            )

    async def test_unverified_signature_never_touches_db(self) -> None:
        raw_body = json.dumps(
            {
                "id": "evt_bad",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": 199.90},
            }
        ).encode()
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            res = await self.client.post(
                "/api/payments/webhook",
                content=raw_body,
                headers={"X-Signature": _sign(raw_body, secret="forged-secret")},
            )
        self.assertEqual(res.status_code, 401)
        self.assertEqual(res.json()["error"]["code"], "INVALID_WEBHOOK_SIGNATURE")
        self.assertNotIn("forged-secret", res.text)
        self.session.commit.assert_not_awaited()
        self.assertEqual(self.session.added, [])

    async def test_invalid_json_and_nonstandard_constants_rejected(self) -> None:
        for bad_body in (
            b"",
            b"{invalid",
            b'{"id":"e1","type":"payment.succeeded","data":{"order_id":"x","amount":NaN}}',
            b'{"id":"e1","type":"payment.succeeded","data":{"order_id":"x","amount":Infinity}}',
            b'{"id":"e1","type":"payment.succeeded","data":{"order_id":"x","amount":-Infinity}}',
        ):
            res = await self._post_signed(bad_body)
            self.assertEqual(res.status_code, 400, msg=f"Body: {bad_body!r}")
            self.assertEqual(res.json()["error"]["code"], "INVALID_JSON")
        self.session.commit.assert_not_awaited()

    async def test_payment_succeeded_with_exact_decimal_json_number(self) -> None:
        raw_body = (
            f'{{"id":"evt_ok","type":"payment.succeeded",'
            f'"data":{{"order_id":"{self.order_id}","amount":199.90}}}}'
        ).encode()
        res = await self._post_signed(raw_body)
        self.assertEqual(res.status_code, 200)
        self.assertEqual(
            res.json(),
            {
                "status": "processed",
                "event_id": "evt_ok",
                "order_id": str(self.order_id),
                "payment_status": "SUCCEEDED",
            },
        )
        self.assertEqual(self.order.payment_status, PaymentStatus.SUCCEEDED)
        self.assertIsNotNone(self.order.paid_at)
        events = [o for o in self.session.added if isinstance(o, PaymentEvent)]
        order_events = [o for o in self.session.added if isinstance(o, OrderEvent)]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].amount, Decimal("199.90"))
        self.assertEqual(events[0].payload["data"]["amount"], "199.90")
        self.assertEqual(len(order_events), 1)
        self.assertEqual(order_events[0].event_type, "payment.succeeded")
        self.session.commit.assert_awaited_once()

    async def test_payment_failed_and_late_failure_after_succeeded(self) -> None:
        fail_body = json.dumps(
            {
                "id": "evt_fail",
                "type": "payment.failed",
                "data": {"order_id": str(self.order_id), "amount": "199.90"},
            }
        ).encode()
        res_fail = await self._post_signed(fail_body)
        self.assertEqual(res_fail.status_code, 200)
        self.assertEqual(res_fail.json()["payment_status"], "FAILED")
        self.assertEqual(self.order.payment_status, PaymentStatus.FAILED)

        # Now order is SUCCEEDED; late payment.failed must NOT downgrade it.
        self.order.payment_status = PaymentStatus.SUCCEEDED
        self.session = _FakeAsyncSession([self.order, None])
        late_fail_body = json.dumps(
            {
                "id": "evt_late_fail",
                "type": "payment.failed",
                "data": {"order_id": str(self.order_id), "amount": "199.90"},
            }
        ).encode()
        res_late = await self._post_signed(late_fail_body)
        self.assertEqual(res_late.status_code, 200)
        self.assertEqual(res_late.json()["status"], "ignored")
        self.assertEqual(res_late.json()["payment_status"], "SUCCEEDED")
        self.assertEqual(self.order.payment_status, PaymentStatus.SUCCEEDED)
        audit = [o for o in self.session.added if isinstance(o, OrderEvent)][0]
        self.assertEqual(audit.event_type, "payment.failed.ignored")

        # Second payment.succeeded with a different event_id keeps original paid_at.
        original_paid_at = self.order.paid_at
        self.session = _FakeAsyncSession([self.order, None])
        second_ok = json.dumps(
            {
                "id": "evt_second_ok",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "199.90"},
            }
        ).encode()
        res_second_ok = await self._post_signed(second_ok)
        self.assertEqual(res_second_ok.status_code, 200)
        self.assertEqual(res_second_ok.json()["status"], "ignored")
        self.assertEqual(res_second_ok.json()["payment_status"], "SUCCEEDED")
        self.assertEqual(self.order.paid_at, original_paid_at)
        audit_ok = [o for o in self.session.added if isinstance(o, OrderEvent)][0]
        self.assertEqual(audit_ok.event_type, "payment.succeeded.ignored")

    async def test_amount_mismatch_rolls_back(self) -> None:
        raw_body = json.dumps(
            {
                "id": "evt_mismatch",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "199.89"},
            }
        ).encode()
        res = await self._post_signed(raw_body)
        self.assertEqual(res.status_code, 422)
        self.assertEqual(res.json()["error"]["code"], "PAYMENT_AMOUNT_MISMATCH")
        self.assertEqual(self.order.payment_status, PaymentStatus.PENDING)
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()

    async def test_duplicate_event_returns_already_processed_or_409_on_mismatch(self) -> None:
        existing_evt = PaymentEvent(
            event_id="evt_dup",
            order_id=self.order_id,
            event_type="payment.succeeded",
            amount=Decimal("199.90"),
            payload={},
        )
        self.order.payment_status = PaymentStatus.SUCCEEDED
        self.session = _FakeAsyncSession([self.order, existing_evt])
        raw_same = json.dumps(
            {
                "id": "evt_dup",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "199.90"},
            }
        ).encode()
        res_same = await self._post_signed(raw_same)
        self.assertEqual(res_same.status_code, 200)
        self.assertEqual(res_same.json()["status"], "already_processed")
        self.session.commit.assert_not_awaited()

        self.session = _FakeAsyncSession([self.order, existing_evt])
        raw_tampered = json.dumps(
            {
                "id": "evt_dup",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "1.00"},
            }
        ).encode()
        res_conflict = await self._post_signed(raw_tampered)
        self.assertEqual(res_conflict.status_code, 409)
        self.assertEqual(res_conflict.json()["error"]["code"], "PAYMENT_EVENT_CONFLICT")
        self.session.rollback.assert_awaited_once()

    async def test_unrelated_integrity_error_not_treated_as_duplicate(self) -> None:
        class _PgOtherOrig(Exception):
            sqlstate = "23514"
            constraint_name = "ck_orders_total_positive"

        self.session.commit = AsyncMock(side_effect=IntegrityError("ck", {}, _PgOtherOrig("ck")))
        raw_body = json.dumps(
            {
                "id": "evt_other_err",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "199.90"},
            }
        ).encode()
        res = await self._post_signed(raw_body)
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("ck_orders_total_positive", res.text)
        self.session.rollback.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
