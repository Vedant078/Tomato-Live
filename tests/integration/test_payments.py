"""Live PostgreSQL 16 integration tests for M2 payment webhooks and concurrency invariants.

Runs when TEST_DATABASE_URL is set. Cleans up all created rows on teardown.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import time
import unittest
import uuid
from decimal import Decimal
from unittest.mock import patch

import httpx
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import UserRole
from app.db.models import (
    Actor,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentEvent,
    PaymentStatus,
    Restaurant,
)
from app.db.session import get_db_session
from app.main import create_app

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
_TEST_WEBHOOK_SECRET = "integration-test-webhook-secret-m2"


def _sign(raw_body: bytes, secret: str = _TEST_WEBHOOK_SECRET) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode("ascii") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


@unittest.skipUnless(TEST_DATABASE_URL, "Set TEST_DATABASE_URL to run payment integration tests")
class TestPaymentWebhookIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.settings = Settings(
            _env_file=None,
            payment_webhook_secret=_TEST_WEBHOOK_SECRET,
            webhook_tolerance_seconds=300,
        )

        self.customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        self.order_id = uuid.uuid4()
        self.order_2_id = uuid.uuid4()
        async with self.session_factory() as session:
            session.add_all(
                [
                    Actor(id=self.customer_id, role=UserRole.CUSTOMER, name="Pay Customer"),
                    Actor(id=self.restaurant_id, role=UserRole.RESTAURANT, name="Pay Kitchen"),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(
                    id=self.restaurant_id,
                    name="Pay Kitchen",
                    lat=12.9716,
                    lng=77.5946,
                )
            )
            await session.flush()
            session.add_all(
                [
                    Order(
                        id=self.order_id,
                        customer_id=self.customer_id,
                        restaurant_id=self.restaurant_id,
                        status=OrderStatus.PLACED,
                        payment_status=PaymentStatus.PENDING,
                        total=Decimal("249.50"),
                        items=[],
                        pickup_lat=12.9716,
                        pickup_lng=77.5946,
                        delivery_lat=12.975,
                        delivery_lng=77.599,
                    ),
                    Order(
                        id=self.order_2_id,
                        customer_id=self.customer_id,
                        restaurant_id=self.restaurant_id,
                        status=OrderStatus.PLACED,
                        payment_status=PaymentStatus.PENDING,
                        total=Decimal("249.50"),
                        items=[],
                        pickup_lat=12.9716,
                        pickup_lng=77.5946,
                        delivery_lat=12.975,
                        delivery_lng=77.599,
                    ),
                ]
            )
            await session.commit()

        self.app = create_app()

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()
        try:
            async with self.session_factory() as session:
                order_ids = [self.order_id, self.order_2_id]
                await session.execute(
                    delete(PaymentEvent).where(PaymentEvent.order_id.in_(order_ids))
                )
                await session.execute(delete(OrderEvent).where(OrderEvent.order_id.in_(order_ids)))
                await session.execute(delete(Order).where(Order.id.in_(order_ids)))
                await session.execute(
                    delete(Restaurant).where(Restaurant.id == self.restaurant_id)
                )
                await session.execute(
                    delete(Actor).where(Actor.id.in_([self.customer_id, self.restaurant_id]))
                )
                await session.commit()
        finally:
            await self.engine.dispose()

    async def _send(self, payload: dict[str, object]) -> httpx.Response:
        raw_body = json.dumps(payload).encode("utf-8")
        return await self.client.post(
            "/api/payments/webhook",
            content=raw_body,
            headers={"content-type": "application/json", "X-Signature": _sign(raw_body)},
        )

    async def test_valid_webhook_duplicate_and_late_failed(self) -> None:
        event_id = f"evt_{uuid.uuid4().hex}"
        payload = {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        late_fail = {
            "id": f"evt_late_{uuid.uuid4().hex}",
            "type": "payment.failed",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }

        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            res_1 = await self._send(payload)
            res_dup = await self._send(payload)
            res_late = await self._send(late_fail)

        self.assertEqual(res_1.status_code, 200)
        self.assertEqual(res_1.json()["status"], "processed")
        self.assertEqual(res_1.json()["payment_status"], "SUCCEEDED")
        self.assertEqual(res_dup.status_code, 200)
        self.assertEqual(res_dup.json()["status"], "already_processed")
        self.assertEqual(res_late.status_code, 200)
        self.assertEqual(res_late.json()["status"], "ignored")
        self.assertEqual(res_late.json()["payment_status"], "SUCCEEDED")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            self.assertEqual(db_order.payment_status, PaymentStatus.SUCCEEDED)
            self.assertIsNotNone(db_order.paid_at)
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.order_id == self.order_id
                    )
                )
            ).scalar_one()
            self.assertEqual(evt_count, 2)

    async def test_concurrent_same_event_id_applies_once(self) -> None:
        event_id = f"evt_conc_{uuid.uuid4().hex}"
        payload = {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            responses = await asyncio.gather(*[self._send(payload) for _ in range(8)])

        self.assertTrue(all(r.status_code == 200 for r in responses))
        statuses = [r.json()["status"] for r in responses]
        self.assertEqual(statuses.count("processed"), 1)
        self.assertEqual(statuses.count("already_processed"), 7)

        async with self.session_factory() as session:
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.event_id == event_id
                    )
                )
            ).scalar_one()
            order_evt_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id,
                        OrderEvent.event_type == "payment.succeeded",
                    )
                )
            ).scalar_one()
        self.assertEqual(evt_count, 1)
        self.assertEqual(order_evt_count, 1)

    async def test_concurrent_same_event_id_across_two_orders_conflicts(self) -> None:
        shared_event_id = f"evt_cross_{uuid.uuid4().hex}"
        p1 = {
            "id": shared_event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        p2 = {
            "id": shared_event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_2_id), "amount": "249.50"},
        }
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            responses = await asyncio.gather(self._send(p1), self._send(p2))

        codes = sorted(r.status_code for r in responses)
        self.assertEqual(codes, [200, 409])
        conflict = [r for r in responses if r.status_code == 409][0]
        self.assertEqual(conflict.json()["error"]["code"], "PAYMENT_EVENT_CONFLICT")

        # Exactly one order became SUCCEEDED; the other stayed PENDING.
        async with self.session_factory() as session:
            orders = (
                await session.execute(
                    select(Order.payment_status).where(
                        Order.id.in_([self.order_id, self.order_2_id])
                    )
                )
            ).scalars().all()
        self.assertEqual(sorted(s.value for s in orders), ["PENDING", "SUCCEEDED"])

    async def test_concurrent_success_and_failure_preserve_monotonic_invariant(self) -> None:
        payloads = [
            {
                "id": f"evt_mix_s_{uuid.uuid4().hex}_{i}",
                "type": "payment.succeeded",
                "data": {"order_id": str(self.order_id), "amount": "249.50"},
            }
            for i in range(4)
        ] + [
            {
                "id": f"evt_mix_f_{uuid.uuid4().hex}_{i}",
                "type": "payment.failed",
                "data": {"order_id": str(self.order_id), "amount": "249.50"},
            }
            for i in range(4)
        ]

        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            responses = await asyncio.gather(*[self._send(p) for p in payloads])

        self.assertTrue(all(r.status_code == 200 for r in responses))
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.order_id == self.order_id
                    )
                )
            ).scalar_one()
        # Regardless of arrival order, once any payment.succeeded lands, final state is SUCCEEDED.
        self.assertEqual(db_order.payment_status, PaymentStatus.SUCCEEDED)
        self.assertIsNotNone(db_order.paid_at)
        self.assertEqual(evt_count, 8)

    async def test_amount_mismatch_leaves_no_orphan_event(self) -> None:
        event_id = f"evt_badamt_{uuid.uuid4().hex}"
        payload = {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "10.00"},
        }
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            res = await self._send(payload)

        self.assertEqual(res.status_code, 422)
        self.assertEqual(res.json()["error"]["code"], "PAYMENT_AMOUNT_MISMATCH")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.event_id == event_id
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.payment_status, PaymentStatus.PENDING)
        self.assertEqual(evt_count, 0)

    async def test_failed_then_succeeded_then_late_failed_preserves_paid_at(self) -> None:
        fail_evt = {
            "id": f"evt_f1_{uuid.uuid4().hex}",
            "type": "payment.failed",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        ok_evt = {
            "id": f"evt_s1_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        late_fail_evt = {
            "id": f"evt_f2_{uuid.uuid4().hex}",
            "type": "payment.failed",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        tampered_dup_evt = {
            "id": ok_evt["id"],
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "1.00"},
        }

        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            r_fail = await self._send(fail_evt)
            r_ok = await self._send(ok_evt)
            async with self.session_factory() as session:
                paid_at_after_success = (
                    await session.execute(select(Order.paid_at).where(Order.id == self.order_id))
                ).scalar_one()
            r_late = await self._send(late_fail_evt)
            r_tampered = await self._send(tampered_dup_evt)

        self.assertEqual(r_fail.status_code, 200)
        self.assertEqual(r_fail.json()["payment_status"], "FAILED")
        self.assertEqual(r_ok.status_code, 200)
        self.assertEqual(r_ok.json()["payment_status"], "SUCCEEDED")
        self.assertEqual(r_late.status_code, 200)
        self.assertEqual(r_late.json()["status"], "ignored")
        self.assertEqual(r_late.json()["payment_status"], "SUCCEEDED")
        self.assertEqual(r_tampered.status_code, 409)
        self.assertEqual(r_tampered.json()["error"]["code"], "PAYMENT_EVENT_CONFLICT")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.order_id == self.order_id
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.payment_status, PaymentStatus.SUCCEEDED)
        self.assertEqual(db_order.paid_at, paid_at_after_success)
        self.assertEqual(evt_count, 3)

    async def test_order_not_found_leaves_no_payment_event(self) -> None:
        event_id = f"evt_missing_{uuid.uuid4().hex}"
        payload = {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(uuid.uuid4()), "amount": "249.50"},
        }
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            res = await self._send(payload)

        self.assertEqual(res.status_code, 404)
        self.assertEqual(res.json()["error"]["code"], "ORDER_NOT_FOUND")
        async with self.session_factory() as session:
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.event_id == event_id
                    )
                )
            ).scalar_one()
        self.assertEqual(evt_count, 0)

    async def test_unrelated_integrity_error_leaves_no_orphan_records(self) -> None:
        original_factory = self.session_factory

        class _BadEventSession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            def add(self, obj: object) -> None:
                if isinstance(obj, Order):
                    obj.total = Decimal("-1.00")
                if isinstance(obj, PaymentEvent):
                    obj.event_type = "x" * 200  # Exceeds VARCHAR(100)
                self._inner.add(obj)

        async def _override_bad_db():
            async with original_factory() as session:
                yield _BadEventSession(session)

        self.app.dependency_overrides[get_db_session] = _override_bad_db
        event_id = f"evt_db_err_{uuid.uuid4().hex}"
        payload = {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(self.order_id), "amount": "249.50"},
        }
        with patch("app.modules.payments.service.get_settings", return_value=self.settings):
            res = await self._send(payload)

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("character varying", res.text)

        async with original_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            evt_count = (
                await session.execute(
                    select(func.count()).select_from(PaymentEvent).where(
                        PaymentEvent.event_id == event_id
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.payment_status, PaymentStatus.PENDING)
        self.assertEqual(evt_count, 0)


if __name__ == "__main__":
    unittest.main()
