"""Live PostgreSQL 16 integration tests for M3 order state machine, outbox, and concurrency.

Runs when TEST_DATABASE_URL is set. Cleans up all created rows on teardown.
"""

from __future__ import annotations

import asyncio
import os
import unittest
import uuid
from datetime import UTC, datetime, timedelta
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
    DispatchOffer,
    DispatchOfferStatus,
    DispatchOutbox,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.db.session import get_db_session
from app.main import create_app
from app.redis_client.client import get_redis_client

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


@unittest.skipUnless(TEST_DATABASE_URL, "Set TEST_DATABASE_URL to run M3 state machine tests")
class TestOrderStateMachineIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-orders-m3",
        )

        self.customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        self.rider_id = uuid.uuid4()
        self.rider_2_id = uuid.uuid4()
        self.admin_id = uuid.uuid4()
        self.order_id = uuid.uuid4()

        async with self.session_factory() as session:
            session.add_all(
                [
                    Actor(id=self.customer_id, role=UserRole.CUSTOMER),
                    Actor(id=self.restaurant_id, role=UserRole.RESTAURANT),
                    Actor(id=self.rider_id, role=UserRole.RIDER),
                    Actor(id=self.rider_2_id, role=UserRole.RIDER),
                    Actor(id=self.admin_id, role=UserRole.ADMIN),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(id=self.restaurant_id, name="SM Kitchen", lat=12.9716, lng=77.5946)
            )
            session.add_all(
                [
                    Rider(id=self.rider_id, capacity=2, active_order_count=0, is_online=True),
                    Rider(id=self.rider_2_id, capacity=2, active_order_count=0, is_online=True),
                ]
            )
            await session.flush()
            session.add(
                Order(
                    id=self.order_id,
                    customer_id=self.customer_id,
                    restaurant_id=self.restaurant_id,
                    status=OrderStatus.PLACED,
                    payment_status=PaymentStatus.PENDING,
                    total=Decimal("320.00"),
                    items=[
                        {
                            "name": "Pulao",
                            "unit_price": "160.00",
                            "quantity": 2,
                            "line_total": "320.00",
                        }
                    ],
                    pickup_lat=12.9716,
                    pickup_lng=77.5946,
                    delivery_lat=12.975,
                    delivery_lng=77.599,
                )
            )
            await session.commit()

        self.customer_tok = create_access_token(
            str(self.customer_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.rest_tok = create_access_token(
            str(self.restaurant_id), UserRole.RESTAURANT, settings=self.settings
        )
        self.rider_tok = create_access_token(
            str(self.rider_id), UserRole.RIDER, settings=self.settings
        )
        self.admin_tok = create_access_token(
            str(self.admin_id), UserRole.ADMIN, settings=self.settings
        )

        self.app = create_app()

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_redis_client] = lambda: None
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()
        try:
            async with self.session_factory() as session:
                await session.execute(
                    delete(DispatchOutbox).where(DispatchOutbox.order_id == self.order_id)
                )
                await session.execute(
                    delete(DispatchOffer).where(DispatchOffer.order_id == self.order_id)
                )
                await session.execute(
                    delete(OrderEvent).where(OrderEvent.order_id == self.order_id)
                )
                await session.execute(delete(Order).where(Order.id == self.order_id))
                await session.execute(
                    delete(Rider).where(Rider.id.in_([self.rider_id, self.rider_2_id]))
                )
                await session.execute(
                    delete(Restaurant).where(Restaurant.id == self.restaurant_id)
                )
                await session.execute(
                    delete(Actor).where(
                        Actor.id.in_(
                            [
                                self.customer_id,
                                self.restaurant_id,
                                self.rider_id,
                                self.rider_2_id,
                                self.admin_id,
                            ]
                        )
                    )
                )
                await session.commit()
        finally:
            await self.engine.dispose()

    async def _transition(
        self, token: str, status: str, reason: str | None = None
    ) -> httpx.Response:
        body: dict[str, str] = {"status": status}
        if reason is not None:
            body["reason"] = reason
        return await self.client.post(
            f"/api/orders/{self.order_id}/status",
            json=body,
            headers={"Authorization": f"Bearer {token}"},
        )

    async def test_full_lifecycle_payment_gate_outbox_and_rider_release(self) -> None:
        with patch("app.core.security.get_settings", return_value=self.settings):
            # Unpaid accept rejected, DB unchanged.
            r_unpaid = await self._transition(self.rest_tok, "ACCEPTED")
            self.assertEqual(r_unpaid.status_code, 409)
            self.assertEqual(r_unpaid.json()["error"]["code"], "PAYMENT_REQUIRED")

            # Mark payment succeeded in DB (M2 responsibility).
            async with self.session_factory() as session:
                order = (
                    await session.execute(select(Order).where(Order.id == self.order_id))
                ).scalar_one()
                order.payment_status = PaymentStatus.SUCCEEDED
                await session.commit()

            r_acc = await self._transition(self.rest_tok, "ACCEPTED")
            self.assertEqual(r_acc.status_code, 200)
            self.assertEqual(r_acc.json()["status"], "ACCEPTED")

            r_ready = await self._transition(self.rest_tok, "READY")
            self.assertEqual(r_ready.status_code, 200)
            self.assertEqual(r_ready.json()["status"], "READY")

            # Simulate rider assignment (M4 responsibility) with active_order_count = 1.
            async with self.session_factory() as session:
                order = (
                    await session.execute(select(Order).where(Order.id == self.order_id))
                ).scalar_one()
                rider = (
                    await session.execute(select(Rider).where(Rider.id == self.rider_id))
                ).scalar_one()
                order.rider_id = self.rider_id
                rider.active_order_count = 1
                await session.commit()

            r_pick = await self._transition(self.rider_tok, "PICKED_UP")
            self.assertEqual(r_pick.status_code, 200)
            self.assertEqual(r_pick.json()["status"], "PICKED_UP")

            r_del = await self._transition(self.rider_tok, "DELIVERED")
            self.assertEqual(r_del.status_code, 200)
            self.assertEqual(r_del.json()["status"], "DELIVERED")
            self.assertEqual(r_del.json()["eta_seconds"], 0)

            # Terminal state cannot transition further.
            r_after = await self._transition(self.admin_tok, "CANCELLED")
            self.assertEqual(r_after.status_code, 409)

        async with self.session_factory() as session:
            outbox_count = (
                await session.execute(
                    select(func.count()).select_from(DispatchOutbox).where(
                        DispatchOutbox.order_id == self.order_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id
                    )
                )
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
        self.assertEqual(outbox_count, 1)
        self.assertEqual(event_count, 4)
        self.assertEqual(rider.active_order_count, 0)

    async def test_concurrent_ready_creates_exactly_one_event_and_outbox(self) -> None:
        async with self.session_factory() as session:
            order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            order.payment_status = PaymentStatus.SUCCEEDED
            order.status = OrderStatus.ACCEPTED
            await session.commit()

        with patch("app.core.security.get_settings", return_value=self.settings):
            responses = await asyncio.gather(
                *[self._transition(self.rest_tok, "READY") for _ in range(8)]
            )

        codes = sorted(r.status_code for r in responses)
        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), 7)

        async with self.session_factory() as session:
            outbox_count = (
                await session.execute(
                    select(func.count()).select_from(DispatchOutbox).where(
                        DispatchOutbox.order_id == self.order_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id,
                        OrderEvent.event_type == "order.ready",
                    )
                )
            ).scalar_one()
        self.assertEqual(outbox_count, 1)
        self.assertEqual(event_count, 1)

    async def test_concurrent_cancel_releases_rider_capacity_once_and_cancels_offer(self) -> None:
        offer_id = uuid.uuid4()
        async with self.session_factory() as session:
            order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            order.payment_status = PaymentStatus.SUCCEEDED
            order.status = OrderStatus.READY
            order.rider_id = self.rider_id
            rider.active_order_count = 1
            session.add(
                DispatchOffer(
                    id=offer_id,
                    order_id=self.order_id,
                    rider_id=self.rider_2_id,
                    status=DispatchOfferStatus.PENDING,
                    distance_km=1.4,
                    attempt_number=1,
                    expires_at=datetime.now(tz=UTC) + timedelta(seconds=30),
                )
            )
            await session.commit()

        with patch("app.core.security.get_settings", return_value=self.settings):
            responses = await asyncio.gather(
                *[
                    self._transition(tok, "CANCELLED", reason="Concurrent cancel")
                    for tok in (self.rest_tok, self.admin_tok, self.rest_tok, self.admin_tok)
                ]
            )

        codes = sorted(r.status_code for r in responses)
        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), 3)

        async with self.session_factory() as session:
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            offer = (
                await session.execute(select(DispatchOffer).where(DispatchOffer.id == offer_id))
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id,
                        OrderEvent.event_type == "order.cancelled",
                    )
                )
            ).scalar_one()
        self.assertEqual(rider.active_order_count, 0)
        self.assertEqual(offer.status, DispatchOfferStatus.CANCELLED)
        self.assertIsNotNone(offer.responded_at)
        self.assertEqual(event_count, 1)

    async def test_ready_commit_failure_rolls_back_status_event_and_outbox(self) -> None:
        async with self.session_factory() as session:
            order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            order.payment_status = PaymentStatus.SUCCEEDED
            order.status = OrderStatus.ACCEPTED
            await session.commit()

        original_factory = self.session_factory

        class _FailingCommitSession:
            def __init__(self, inner: AsyncSession) -> None:
                self._inner = inner

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            async def commit(self) -> None:
                raise RuntimeError("simulated ready commit error")

        async def _override_failing_db():
            async with original_factory() as session:
                yield _FailingCommitSession(session)

        self.app.dependency_overrides[get_db_session] = _override_failing_db
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self._transition(self.rest_tok, "READY")

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("simulated ready commit error", res.text)

        async with original_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            outbox_count = (
                await session.execute(
                    select(func.count()).select_from(DispatchOutbox).where(
                        DispatchOutbox.order_id == self.order_id
                    )
                )
            ).scalar_one()
            event_count = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.status, OrderStatus.ACCEPTED)
        self.assertIsNone(db_order.ready_at)
        self.assertEqual(outbox_count, 0)
        self.assertEqual(event_count, 0)

    async def test_cancel_with_zero_rider_capacity_rolls_back_all_changes(self) -> None:
        offer_id = uuid.uuid4()
        async with self.session_factory() as session:
            order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            order.payment_status = PaymentStatus.SUCCEEDED
            order.status = OrderStatus.READY
            order.rider_id = self.rider_id
            rider.active_order_count = 0
            session.add(
                DispatchOffer(
                    id=offer_id,
                    order_id=self.order_id,
                    rider_id=self.rider_2_id,
                    status=DispatchOfferStatus.PENDING,
                    distance_km=1.4,
                    attempt_number=1,
                    expires_at=datetime.now(tz=UTC) + timedelta(seconds=30),
                )
            )
            await session.commit()

        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self._transition(self.rest_tok, "CANCELLED", reason="Inconsistent test")

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "RIDER_CAPACITY_INCONSISTENT")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            offer = (
                await session.execute(select(DispatchOffer).where(DispatchOffer.id == offer_id))
            ).scalar_one()
            cancel_events = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id,
                        OrderEvent.event_type == "order.cancelled",
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.status, OrderStatus.READY)
        self.assertIsNone(db_order.cancelled_at)
        self.assertIsNone(db_order.cancel_reason)
        self.assertEqual(rider.active_order_count, 0)
        self.assertEqual(offer.status, DispatchOfferStatus.PENDING)
        self.assertIsNone(offer.responded_at)
        self.assertEqual(cancel_events, 0)

    async def test_deliver_with_zero_rider_capacity_rolls_back_all_changes(self) -> None:
        async with self.session_factory() as session:
            order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            order.payment_status = PaymentStatus.SUCCEEDED
            order.status = OrderStatus.PICKED_UP
            order.rider_id = self.rider_id
            order.eta_seconds = 300
            rider.active_order_count = 0
            await session.commit()

        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self._transition(self.rider_tok, "DELIVERED")

        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "RIDER_CAPACITY_INCONSISTENT")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == self.order_id))
            ).scalar_one()
            rider = (
                await session.execute(select(Rider).where(Rider.id == self.rider_id))
            ).scalar_one()
            delivered_events = (
                await session.execute(
                    select(func.count()).select_from(OrderEvent).where(
                        OrderEvent.order_id == self.order_id,
                        OrderEvent.event_type == "order.delivered",
                    )
                )
            ).scalar_one()
        self.assertEqual(db_order.status, OrderStatus.PICKED_UP)
        self.assertIsNone(db_order.delivered_at)
        self.assertEqual(db_order.eta_seconds, 300)
        self.assertEqual(rider.active_order_count, 0)
        self.assertEqual(delivered_events, 0)


if __name__ == "__main__":
    unittest.main()
