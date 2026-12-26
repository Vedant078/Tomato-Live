"""Live PostgreSQL 16 + Redis 7 integration tests for M8 AI support and ops delays.

Runs when TEST_DATABASE_URL is set. Mocks LLM providers (never makes paid API calls).
"""

from __future__ import annotations

import os
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

import httpx
from sqlalchemy import delete, select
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
from app.modules.support.providers import ProviderError

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


class _FailingProvider:
    name = "openai"

    async def generate(self, **_: object) -> None:
        raise ProviderError("rate_limited", provider="openai", retryable=True)


@unittest.skipUnless(
    TEST_DATABASE_URL,
    "Set TEST_DATABASE_URL to run M8 support integration tests",
)
class TestSupportIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-m8-support",
            gemini_api_key=None,
            openai_api_key=None,
            rider_offline_threshold_seconds=60,
        )

        self._actor_ids: list[uuid.UUID] = []
        self._rider_ids: list[uuid.UUID] = []
        self._restaurant_ids: list[uuid.UUID] = []
        self._order_ids: list[uuid.UUID] = []

        self.cust_id = uuid.uuid4()
        self.other_cust_id = uuid.uuid4()
        self.rest_id = uuid.uuid4()
        self.rider_id = uuid.uuid4()
        self.other_rider_id = uuid.uuid4()
        self.admin_id = uuid.uuid4()
        self._actor_ids.extend(
            [
                self.cust_id,
                self.other_cust_id,
                self.rest_id,
                self.rider_id,
                self.other_rider_id,
                self.admin_id,
            ]
        )
        self._restaurant_ids.append(self.rest_id)
        self._rider_ids.extend([self.rider_id, self.other_rider_id])

        now = datetime.now(tz=UTC)
        async with self.session_factory() as session:
            session.add_all(
                [
                    Actor(id=self.cust_id, role=UserRole.CUSTOMER, name="Support Cust"),
                    Actor(id=self.other_cust_id, role=UserRole.CUSTOMER, name="Other Cust"),
                    Actor(id=self.rest_id, role=UserRole.RESTAURANT, name="Support Rest"),
                    Actor(id=self.rider_id, role=UserRole.RIDER, name="Support Rider"),
                    Actor(id=self.other_rider_id, role=UserRole.RIDER, name="Other Rider"),
                    Actor(id=self.admin_id, role=UserRole.ADMIN, name="Support Admin"),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(id=self.rest_id, name="Support Kitchen", lat=12.9716, lng=77.5946)
            )
            session.add_all(
                [
                    Rider(
                        id=self.rider_id,
                        capacity=2,
                        active_order_count=1,
                        is_online=True,
                        last_lat=12.975,
                        last_lng=77.597,
                        last_seen_at=now,
                    ),
                    Rider(
                        id=self.other_rider_id,
                        capacity=2,
                        active_order_count=0,
                        is_online=True,
                        last_lat=12.999,
                        last_lng=77.699,
                        last_seen_at=now,
                    ),
                ]
            )
            await session.commit()

        self.cust_tok = create_access_token(
            str(self.cust_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.other_cust_tok = create_access_token(
            str(self.other_cust_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.rest_tok = create_access_token(
            str(self.rest_id), UserRole.RESTAURANT, settings=self.settings
        )
        self.rider_tok = create_access_token(
            str(self.rider_id), UserRole.RIDER, settings=self.settings
        )
        self.other_rider_tok = create_access_token(
            str(self.other_rider_id), UserRole.RIDER, settings=self.settings
        )
        self.admin_tok = create_access_token(
            str(self.admin_id), UserRole.ADMIN, settings=self.settings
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
                if self._order_ids:
                    await session.execute(
                        delete(DispatchOutbox).where(DispatchOutbox.order_id.in_(self._order_ids))
                    )
                    await session.execute(
                        delete(DispatchOffer).where(DispatchOffer.order_id.in_(self._order_ids))
                    )
                    await session.execute(
                        delete(OrderEvent).where(OrderEvent.order_id.in_(self._order_ids))
                    )
                    await session.execute(delete(Order).where(Order.id.in_(self._order_ids)))
                if self._rider_ids:
                    await session.execute(delete(Rider).where(Rider.id.in_(self._rider_ids)))
                if self._restaurant_ids:
                    await session.execute(
                        delete(Restaurant).where(Restaurant.id.in_(self._restaurant_ids))
                    )
                if self._actor_ids:
                    await session.execute(delete(Actor).where(Actor.id.in_(self._actor_ids)))
                await session.commit()
        finally:
            await self.engine.dispose()

    async def _create_order(
        self,
        *,
        status: OrderStatus = OrderStatus.READY,
        payment_status: PaymentStatus = PaymentStatus.SUCCEEDED,
        rider_id: uuid.UUID | None = None,
        with_expired_offer: bool = False,
    ) -> Order:
        now = datetime.now(tz=UTC)
        order = Order(
            id=uuid.uuid4(),
            customer_id=self.cust_id,
            restaurant_id=self.rest_id,
            rider_id=rider_id,
            status=status,
            payment_status=payment_status,
            total=Decimal("220.00"),
            items=[],
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            delivery_lat=12.9800,
            delivery_lng=77.6000,
            eta_seconds=None,
            ready_at=now if status == OrderStatus.READY else None,
        )
        self._order_ids.append(order.id)
        async with self.session_factory() as session:
            session.add(order)
            await session.flush()
            if with_expired_offer:
                session.add(
                    DispatchOffer(
                        id=uuid.uuid4(),
                        order_id=order.id,
                        rider_id=self.other_rider_id,
                        status=DispatchOfferStatus.EXPIRED,
                        distance_km=1.2,
                        attempt_number=1,
                        created_at=now - timedelta(seconds=60),
                        expires_at=now - timedelta(seconds=30),
                        responded_at=now - timedelta(seconds=30),
                    )
                )
            await session.commit()
        return order

    async def test_support_fallback_grounds_status_payment_and_persists_delay(self) -> None:
        order = await self._create_order(
            status=OrderStatus.READY,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=None,
            with_expired_offer=True,
        )
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.support.agent.get_settings", return_value=self.settings),
            patch("app.modules.support.tools.get_settings", return_value=self.settings),
        ):
            resp = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(order.id), "question": "why is my order late?"},
                headers={"Authorization": f"Bearer {self.cust_tok}"},
            )

        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["provider_used"], "deterministic_fallback")
        self.assertEqual(body["status"], "READY")
        self.assertEqual(body["payment_status"], "SUCCEEDED")
        self.assertEqual(body["delay_reason"], "NO_RIDER_AVAILABLE")
        self.assertIsNone(body["eta_seconds"])
        self.assertIn("unavailable", body["answer"].lower())
        self.assertIn("get_order_snapshot", body["tools_called"])
        self.assertIn("classify_delay_reason", body["tools_called"])

        # Delay classification persisted to PostgreSQL and exposed via admin GET /api/ops/delays.
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
        self.assertEqual(db_order.delay_reason, "NO_RIDER_AVAILABLE")

        with patch("app.core.security.get_settings", return_value=self.settings):
            r_cust_ops = await self.client.get(
                "/api/ops/delays",
                headers={"Authorization": f"Bearer {self.cust_tok}"},
            )
            r_admin_ops = await self.client.get(
                "/api/ops/delays",
                headers={"Authorization": f"Bearer {self.admin_tok}"},
            )
        self.assertEqual(r_cust_ops.status_code, 403)
        self.assertEqual(r_admin_ops.status_code, 200)
        self.assertTrue(
            any(item["order_id"] == str(order.id) for item in r_admin_ops.json()["orders"])
        )

    async def test_authorization_and_non_disclosure_for_missing_or_inaccessible(self) -> None:
        order = await self._create_order(
            status=OrderStatus.PICKED_UP,
            rider_id=self.rider_id,
        )
        missing_id = uuid.uuid4()

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.support.agent.get_settings", return_value=self.settings),
            patch("app.modules.support.tools.get_settings", return_value=self.settings),
        ):
            # Allowed: owner customer, restaurant, assigned rider, admin.
            for tok in (self.cust_tok, self.rest_tok, self.rider_tok, self.admin_tok):
                r = await self.client.post(
                    "/api/support/ask",
                    json={"order_id": str(order.id), "question": "where is my order?"},
                    headers={"Authorization": f"Bearer {tok}"},
                )
                self.assertEqual(r.status_code, 200)
                self.assertEqual(r.json()["status"], "PICKED_UP")
                self.assertEqual(r.json()["grounded_facts"]["rider"]["id"], str(self.rider_id))

            # Denied actors get IDENTICAL safe response as missing order (zero existence leak).
            r_other_cust = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(order.id), "question": "status?"},
                headers={"Authorization": f"Bearer {self.other_cust_tok}"},
            )
            r_other_rider = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(order.id), "question": "status?"},
                headers={"Authorization": f"Bearer {self.other_rider_tok}"},
            )
            r_missing = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(missing_id), "question": "status?"},
                headers={"Authorization": f"Bearer {self.cust_tok}"},
            )
            self.assertEqual(r_other_cust.status_code, 200)
            self.assertEqual(r_other_rider.status_code, 200)
            self.assertEqual(r_missing.status_code, 200)
            self.assertEqual(r_other_cust.json()["answer"], r_missing.json()["answer"])
            self.assertEqual(r_other_rider.json()["answer"], r_missing.json()["answer"])
            self.assertIsNone(r_other_cust.json()["status"])
            self.assertIsNone(r_other_rider.json()["status"])

            # Unauthenticated request rejected with 401.
            r_unauth = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(order.id), "question": "status?"},
            )
            self.assertEqual(r_unauth.status_code, 401)

    async def test_provider_failure_triggers_safe_grounded_fallback(self) -> None:
        order = await self._create_order(
            status=OrderStatus.PLACED,
            payment_status=PaymentStatus.PENDING,
        )
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.support.agent.get_settings", return_value=self.settings),
            patch("app.modules.support.tools.get_settings", return_value=self.settings),
            patch(
                "app.modules.support.agent.select_support_provider",
                return_value=_FailingProvider(),
            ),
        ):
            resp = await self.client.post(
                "/api/support/ask",
                json={"order_id": str(order.id), "question": "why not accepted?"},
                headers={"Authorization": f"Bearer {self.cust_tok}"},
            )
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["provider_used"], "deterministic_fallback")
        self.assertEqual(body["status"], "PLACED")
        self.assertEqual(body["payment_status"], "PENDING")
        self.assertEqual(body["delay_reason"], "PAYMENT_PENDING")
