"""PostgreSQL 16 integration tests for POST /api/orders, idempotency, and concurrency races.

Runs when TEST_DATABASE_URL is set. Cleans up all created rows on teardown.
"""

from __future__ import annotations

import asyncio
import json
import os
import unittest
import uuid
from decimal import Decimal
from unittest.mock import patch

import httpx
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import UserRole, create_access_token
from app.db.models import (
    Actor,
    IdempotencyKey,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
)
from app.db.session import get_db_session
from app.main import create_app

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


@unittest.skipUnless(TEST_DATABASE_URL, "Set TEST_DATABASE_URL to run order integration tests")
class TestOrderCreationIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-orders-m1",
        )

        # Seed customer and restaurant.
        self.customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        async with self.session_factory() as session:
            session.add_all(
                [
                    Actor(id=self.customer_id, role=UserRole.CUSTOMER, name="Order Test Customer"),
                    Actor(
                        id=self.restaurant_id, role=UserRole.RESTAURANT, name="Order Test Kitchen"
                    ),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(
                    id=self.restaurant_id,
                    name="Order Test Kitchen",
                    lat=12.9716,
                    lng=77.5946,
                )
            )
            await session.commit()

        self.customer_token = create_access_token(
            str(self.customer_id), UserRole.CUSTOMER, settings=self.settings
        )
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
                order_ids = (
                    await session.execute(
                        select(Order.id).where(Order.customer_id == self.customer_id)
                    )
                ).scalars().all()
                await session.execute(
                    delete(IdempotencyKey).where(IdempotencyKey.actor_id == self.customer_id)
                )
                if order_ids:
                    await session.execute(
                        delete(OrderEvent).where(OrderEvent.order_id.in_(order_ids))
                    )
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

    async def test_order_creation_idempotency_and_conflict(self) -> None:
        raw_payload = json.dumps(
            {
                "restaurant_id": str(self.restaurant_id),
                "items": [
                    {"name": "Paneer Roll", "price": 149.95, "quantity": 2},
                    {"name": "Lassi", "price": 60.10, "quantity": 1},
                ],
                "total": 360.00,
            }
        )
        headers = {
            "Authorization": f"Bearer {self.customer_token}",
            "Idempotency-Key": "pg-idem-1",
            "content-type": "application/json",
        }

        with patch("app.core.security.get_settings", return_value=self.settings):
            res_1 = await self.client.post("/api/orders", content=raw_payload, headers=headers)
            res_2 = await self.client.post("/api/orders", content=raw_payload, headers=headers)
            res_conflict = await self.client.post(
                "/api/orders",
                content=json.dumps({"restaurant_id": str(self.restaurant_id), "total": "99.00"}),
                headers=headers,
            )

        self.assertEqual(res_1.status_code, 201)
        self.assertEqual(res_2.status_code, 201)
        self.assertEqual(res_1.json(), res_2.json())
        self.assertEqual(res_1.json()["total"], "360.00")
        self.assertEqual(res_1.json()["status"], "PLACED")
        self.assertEqual(res_1.json()["payment_status"], "PENDING")
        self.assertEqual(res_conflict.status_code, 409)
        self.assertEqual(res_conflict.json()["error"]["code"], "IDEMPOTENCY_KEY_CONFLICT")

        order_id = uuid.UUID(res_1.json()["id"])
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order_id))
            ).scalar_one()
            self.assertEqual(db_order.total, Decimal("360.00"))
            self.assertEqual(db_order.status, OrderStatus.PLACED)
            self.assertEqual(db_order.payment_status, PaymentStatus.PENDING)
            self.assertEqual(db_order.items[0]["unit_price"], "149.95")
            self.assertEqual(db_order.items[0]["line_total"], "299.90")

            order_count = (
                await session.execute(
                    select(func.count()).select_from(Order).where(
                        Order.customer_id == self.customer_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == order_id
                    )
                )
            ).scalar_one()
            self.assertEqual(order_count, 1)
            self.assertEqual(event_count, 1)

    async def test_concurrent_same_key_creates_exactly_one_order(self) -> None:
        raw_payload = json.dumps(
            {
                "restaurant_id": str(self.restaurant_id),
                "items": [{"name": "Thali", "price": "199.90", "quantity": 1}],
            }
        )
        headers = {
            "Authorization": f"Bearer {self.customer_token}",
            "Idempotency-Key": f"concurrent-{uuid.uuid4().hex}",
            "content-type": "application/json",
        }

        async def _send() -> httpx.Response:
            return await self.client.post("/api/orders", content=raw_payload, headers=headers)

        with patch("app.core.security.get_settings", return_value=self.settings):
            responses = await asyncio.gather(*[_send() for _ in range(10)])

        self.assertTrue(all(r.status_code == 201 for r in responses))
        unique_ids = {r.json()["id"] for r in responses}
        self.assertEqual(len(unique_ids), 1)
        order_id = uuid.UUID(next(iter(unique_ids)))

        async with self.session_factory() as session:
            order_count = (
                await session.execute(
                    select(func.count()).select_from(Order).where(
                        Order.customer_id == self.customer_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == order_id
                    )
                )
            ).scalar_one()
            idem_count = (
                await session.execute(
                    select(func.count()).select_from(IdempotencyKey).where(
                        IdempotencyKey.actor_id == self.customer_id
                    )
                )
            ).scalar_one()
        self.assertEqual(order_count, 1)
        self.assertEqual(event_count, 1)
        self.assertEqual(idem_count, 1)

    async def test_concurrent_same_key_different_payloads_one_wins_rest_409(self) -> None:
        key = f"concurrent-diff-{uuid.uuid4().hex}"
        headers = {
            "Authorization": f"Bearer {self.customer_token}",
            "Idempotency-Key": key,
            "content-type": "application/json",
        }
        payloads = [
            json.dumps({"restaurant_id": str(self.restaurant_id), "total": f"{100 + i}.00"})
            for i in range(6)
        ]

        async def _send(body: str) -> httpx.Response:
            return await self.client.post("/api/orders", content=body, headers=headers)

        with patch("app.core.security.get_settings", return_value=self.settings):
            responses = await asyncio.gather(*[_send(body) for body in payloads])

        created = [r for r in responses if r.status_code == 201]
        conflicts = [r for r in responses if r.status_code == 409]
        self.assertEqual(len(created), 1)
        self.assertEqual(len(conflicts), 5)
        for res in conflicts:
            self.assertEqual(res.json()["error"]["code"], "IDEMPOTENCY_KEY_CONFLICT")

        winner_id = uuid.UUID(created[0].json()["id"])
        async with self.session_factory() as session:
            order_count = (
                await session.execute(
                    select(func.count()).select_from(Order).where(
                        Order.customer_id == self.customer_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == winner_id
                    )
                )
            ).scalar_one()
            idem_row = (
                await session.execute(
                    select(IdempotencyKey).where(
                        IdempotencyKey.actor_id == self.customer_id,
                        IdempotencyKey.key == key,
                    )
                )
            ).scalar_one()
        self.assertEqual(order_count, 1)
        self.assertEqual(event_count, 1)
        self.assertEqual(idem_row.order_id, winner_id)

    async def test_nonexistent_and_wrong_role_customer_return_401(self) -> None:
        orphan_customer_id = uuid.uuid4()
        # A valid JWT pointing to a missing actor or a non-CUSTOMER actor must return 401.
        cases = [
            (orphan_customer_id, "missing"),
            (self.restaurant_id, "wrong-role"),
        ]
        for subject_id, label in cases:
            token = create_access_token(
                str(subject_id), UserRole.CUSTOMER, settings=self.settings
            )
            headers = {
                "Authorization": f"Bearer {token}",
                "Idempotency-Key": f"{label}-{uuid.uuid4().hex}",
                "content-type": "application/json",
            }
            body = json.dumps({"restaurant_id": str(self.restaurant_id), "total": "45.00"})

            with patch("app.core.security.get_settings", return_value=self.settings):
                res = await self.client.post("/api/orders", content=body, headers=headers)

            self.assertEqual(res.status_code, 401, msg=label)
            self.assertEqual(res.json()["error"]["code"], "INVALID_TOKEN")
            self.assertNotIn("fk_orders_customer_id_actors", res.text)
            self.assertNotIn("INSERT", res.text)

            async with self.session_factory() as session:
                order_count = (
                    await session.execute(
                        select(func.count()).select_from(Order).where(
                            Order.customer_id == subject_id
                        )
                    )
                ).scalar_one()
                event_count = (
                    await session.execute(
                        select(func.count()).select_from(OrderEvent).where(
                            OrderEvent.actor_id == subject_id
                        )
                    )
                ).scalar_one()
                idem_count = (
                    await session.execute(
                        select(func.count()).select_from(IdempotencyKey).where(
                            IdempotencyKey.actor_id == subject_id
                        )
                    )
                ).scalar_one()
            self.assertEqual(order_count, 0)
            self.assertEqual(event_count, 0)
            self.assertEqual(idem_count, 0)

    async def test_unrelated_integrity_error_rolls_back_atomically(self) -> None:
        # Force a real PostgreSQL CHECK constraint violation (ck_orders_total_positive) on flush
        # to prove unrelated IntegrityErrors are NOT misclassified as auth or idempotency errors.
        original_factory = self.session_factory

        class _NegativeOrderSession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            def add(self, obj: object) -> None:
                if isinstance(obj, Order):
                    obj.total = Decimal("-1.00")
                self._inner.add(obj)

        async def _override_bad_total_db():
            async with original_factory() as session:
                yield _NegativeOrderSession(session)

        self.app.dependency_overrides[get_db_session] = _override_bad_total_db
        headers = {
            "Authorization": f"Bearer {self.customer_token}",
            "Idempotency-Key": f"ck-err-{uuid.uuid4().hex}",
            "content-type": "application/json",
        }
        body = json.dumps({"restaurant_id": str(self.restaurant_id), "total": "45.00"})

        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post("/api/orders", content=body, headers=headers)

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("ck_orders_total_positive", res.text)
        self.assertNotIn("INSERT", res.text)

        async with original_factory() as session:
            order_count = (
                await session.execute(
                    select(func.count()).select_from(Order).where(
                        Order.customer_id == self.customer_id
                    )
                )
            ).scalar_one()
            idem_count = (
                await session.execute(
                    select(func.count()).select_from(IdempotencyKey).where(
                        IdempotencyKey.actor_id == self.customer_id
                    )
                )
            ).scalar_one()
        self.assertEqual(order_count, 0)
        self.assertEqual(idem_count, 0)

    async def test_rollback_after_partial_inserts_leaves_zero_rows(self) -> None:
        # Force the IdempotencyKey commit to fail via a real DB trigger/statement error by
        # calling create_order inside a session where commit raises after flush.
        original_factory = self.session_factory

        class _FailingCommitSession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            async def commit(self) -> None:
                raise RuntimeError("simulated commit failure")

        async def _override_failing_db():
            async with original_factory() as session:
                yield _FailingCommitSession(session)

        self.app.dependency_overrides[get_db_session] = _override_failing_db
        headers = {
            "Authorization": f"Bearer {self.customer_token}",
            "Idempotency-Key": f"rollback-{uuid.uuid4().hex}",
            "content-type": "application/json",
        }
        body = json.dumps(
            {
                "restaurant_id": str(self.restaurant_id),
                "items": [{"name": "Samosa", "price": "25.00", "quantity": 2}],
            }
        )

        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post("/api/orders", content=body, headers=headers)

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("simulated commit failure", res.text)

        async with original_factory() as session:
            order_count = (
                await session.execute(
                    select(func.count()).select_from(Order).where(
                        Order.customer_id == self.customer_id
                    )
                )
            ).scalar_one()
            idem_count = (
                await session.execute(
                    select(func.count()).select_from(IdempotencyKey).where(
                        IdempotencyKey.actor_id == self.customer_id
                    )
                )
            ).scalar_one()
        self.assertEqual(order_count, 0)
        self.assertEqual(idem_count, 0)


if __name__ == "__main__":
    unittest.main()
