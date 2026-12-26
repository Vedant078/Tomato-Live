"""Live PostgreSQL 16 + Redis 7 integration tests for M6 rider offers & assignment.

Runs when both TEST_DATABASE_URL and TEST_REDIS_URL are set. Cleans up all test data.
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
from redis.asyncio import Redis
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
from app.modules.dispatch.service import dispatch_order, expire_overdue_offers
from app.modules.orders.schemas import UpdateOrderStatusRequest
from app.modules.orders.service import transition_order_status
from app.redis_client.client import get_redis_client
from app.redis_client.geo import remove_rider_location
from app.redis_client.queue import DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET_KEY

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")

PICKUP_LAT = 12.9716
PICKUP_LNG = 77.5946


@unittest.skipUnless(
    TEST_DATABASE_URL and TEST_REDIS_URL,
    "Set TEST_DATABASE_URL and TEST_REDIS_URL to run M6 rider offer integration tests",
)
class TestRiderOffersIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.redis_client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-m6-offers",
            enable_eval_hooks=True,
            rider_offline_threshold_seconds=60,
            dispatch_offer_timeout_seconds=30,
        )

        self._actor_ids: list[uuid.UUID] = []
        self._rider_ids: list[uuid.UUID] = []
        self._restaurant_ids: list[uuid.UUID] = []
        self._order_ids: list[uuid.UUID] = []

        self.app = create_app()

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_redis_client] = lambda: self.redis_client
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")
        await self.redis_client.delete(DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET_KEY)

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()
        try:
            await self.redis_client.delete(DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET_KEY)
            for rid in self._rider_ids:
                await remove_rider_location(self.redis_client, rid)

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
            await self.redis_client.aclose()
            await self.engine.dispose()

    async def _seed_eval_actors(
        self, *, riders: int = 1, restaurants: int = 1, customers: int = 1, capacity: int = 2
    ) -> dict:
        with (
            patch("app.modules.eval.router.get_settings", return_value=self.settings),
            patch("app.core.security.get_settings", return_value=self.settings),
        ):
            resp = await self.client.post(
                "/api/eval/actors",
                json={
                    "riders": riders,
                    "restaurants": restaurants,
                    "customers": customers,
                    "near": {"lat": PICKUP_LAT, "lng": PICKUP_LNG},
                    "rider_capacity": capacity,
                },
            )
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        for r in data["riders"]:
            rid = uuid.UUID(r["id"])
            self._actor_ids.append(rid)
            self._rider_ids.append(rid)
        for rest in data["restaurants"]:
            rid = uuid.UUID(rest["id"])
            self._actor_ids.append(rid)
            self._restaurant_ids.append(rid)
        for c in data["customers"]:
            self._actor_ids.append(uuid.UUID(c["id"]))
        return data

    async def _create_ready_order(
        self, customer_id: uuid.UUID, restaurant_id: uuid.UUID
    ) -> Order:
        order = Order(
            id=uuid.uuid4(),
            customer_id=customer_id,
            restaurant_id=restaurant_id,
            rider_id=None,
            status=OrderStatus.READY,
            payment_status=PaymentStatus.SUCCEEDED,
            total=Decimal("245.00"),
            items=[
                {
                    "name": "Paneer",
                    "unit_price": "245.00",
                    "quantity": 1,
                    "line_total": "245.00",
                }
            ],
            pickup_lat=PICKUP_LAT,
            pickup_lng=PICKUP_LNG,
            delivery_lat=PICKUP_LAT + 0.01,
            delivery_lng=PICKUP_LNG + 0.01,
            ready_at=datetime.now(tz=UTC),
        )
        self._order_ids.append(order.id)
        async with self.session_factory() as session:
            session.add(order)
            await session.commit()
        return order

    async def _create_offer(
        self,
        order_id: uuid.UUID,
        rider_id: uuid.UUID,
        *,
        expires_in_seconds: int = 30,
        status: DispatchOfferStatus = DispatchOfferStatus.PENDING,
    ) -> DispatchOffer:
        now = datetime.now(tz=UTC)
        offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order_id,
            rider_id=rider_id,
            status=status,
            distance_km=0.5,
            attempt_number=1,
            created_at=now,
            expires_at=now + timedelta(seconds=expires_in_seconds),
        )
        async with self.session_factory() as session:
            session.add(offer)
            await session.commit()
        return offer

    async def test_eval_actors_retrieve_and_accept_offer_end_to_end(self) -> None:
        actors = await self._seed_eval_actors(riders=1, restaurants=1, customers=1, capacity=2)
        rider_id = actors["riders"][0]["id"]
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        async with self.session_factory() as session:
            created = await dispatch_order(
                session, self.redis_client, order.id, settings=self.settings
            )
        assert created is not None

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_list = await self.client.get(
                f"/api/riders/{rider_id}/offers",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
            self.assertEqual(r_list.status_code, 200)
            offers = r_list.json()["offers"]
            self.assertEqual(len(offers), 1)
            self.assertEqual(offers[0]["offer_id"], str(created.id))
            self.assertEqual(offers[0]["order_id"], str(order.id))
            self.assertNotIn("customer_id", offers[0])

            r_accept = await self.client.post(
                f"/api/riders/{rider_id}/offers/{created.id}/accept",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
            self.assertEqual(r_accept.status_code, 200)
            body = r_accept.json()
            self.assertEqual(body["offer_status"], "ACCEPTED")
            self.assertEqual(body["active_order_count"], 1)
            self.assertFalse(body["idempotent_replay"])

            # Accepted offer no longer appears in GET /offers.
            r_list_after = await self.client.get(
                f"/api/riders/{rider_id}/offers",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
            self.assertEqual(r_list_after.json()["offers"], [])

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == uuid.UUID(rider_id)))
            ).scalar_one()
            self.assertEqual(str(db_order.rider_id), rider_id)
            self.assertEqual(db_rider.active_order_count, 1)
            # M5 worker must treat accepted/assigned order as a no-op.
            self.assertIsNone(
                await dispatch_order(
                    session, self.redis_client, order.id, settings=self.settings
                )
            )

    async def test_concurrent_same_offer_accept_is_idempotent_single_increment(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = actors["riders"][0]["id"]
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        offer = await self._create_offer(order.id, uuid.UUID(rider_id))

        async def _accept() -> httpx.Response:
            return await self.client.post(
                f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            responses = await asyncio.gather(*[_accept() for _ in range(5)])

        self.assertTrue(all(r.status_code == 200 for r in responses))
        fresh = [r for r in responses if not r.json()["idempotent_replay"]]
        replays = [r for r in responses if r.json()["idempotent_replay"]]
        self.assertEqual(len(fresh), 1)
        self.assertEqual(len(replays), 4)

        async with self.session_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == uuid.UUID(rider_id)))
            ).scalar_one()
            events = (
                await session.execute(
                    select(func.count(OrderEvent.id)).where(
                        OrderEvent.order_id == order.id,
                        OrderEvent.event_type == "dispatch.offer_accepted",
                    )
                )
            ).scalar_one()
        self.assertEqual(db_rider.active_order_count, 1)
        self.assertEqual(events, 1)

    async def test_capacity_two_concurrent_two_orders_enforces_exact_cap(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        cust_id = uuid.UUID(actors["customers"][0]["id"])
        rest_id = uuid.UUID(actors["restaurants"][0]["id"])

        # Start rider at active_order_count = 1 (1 remaining slot out of capacity 2).
        async with self.session_factory() as session:
            rider = (await session.execute(select(Rider).where(Rider.id == rider_id))).scalar_one()
            rider.active_order_count = 1
            await session.commit()

        order1 = await self._create_ready_order(cust_id, rest_id)
        order2 = await self._create_ready_order(cust_id, rest_id)
        offer1 = await self._create_offer(order1.id, rider_id)
        offer2 = await self._create_offer(order2.id, rider_id)

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r1, r2 = await asyncio.gather(
                self.client.post(
                    f"/api/riders/{rider_id}/offers/{offer1.id}/accept",
                    headers={"Authorization": f"Bearer {rider_tok}"},
                ),
                self.client.post(
                    f"/api/riders/{rider_id}/offers/{offer2.id}/accept",
                    headers={"Authorization": f"Bearer {rider_tok}"},
                ),
            )

        statuses = sorted([r1.status_code, r2.status_code])
        self.assertEqual(statuses, [200, 409])
        loser = r1 if r1.status_code == 409 else r2
        self.assertEqual(loser.json()["error"]["code"], "RIDER_CAPACITY_FULL")

        async with self.session_factory() as session:
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == rider_id))
            ).scalar_one()
            assigned = (
                await session.execute(
                    select(func.count(Order.id)).where(
                        Order.id.in_([order1.id, order2.id]),
                        Order.rider_id == rider_id,
                    )
                )
            ).scalar_one()
        self.assertEqual(db_rider.active_order_count, 2)
        self.assertEqual(assigned, 1)

    async def test_expiry_worker_and_accept_race_stays_consistent(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        offer = await self._create_offer(order.id, rider_id, expires_in_seconds=-1)

        async def _expire() -> int:
            async with self.session_factory() as session:
                return await expire_overdue_offers(session, self.redis_client)

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_accept, _exp = await asyncio.gather(
                self.client.post(
                    f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                    headers={"Authorization": f"Bearer {rider_tok}"},
                ),
                _expire(),
            )

        self.assertEqual(r_accept.status_code, 409)
        self.assertEqual(r_accept.json()["error"]["code"], "OFFER_EXPIRED")

        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == rider_id))
            ).scalar_one()
        self.assertIsNone(db_order.rider_id)
        self.assertEqual(db_rider.active_order_count, 0)

    async def test_cancel_and_accept_race_never_leaks_capacity(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        rest_id = actors["restaurants"][0]["id"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(rest_id),
        )
        offer = await self._create_offer(order.id, rider_id)
        rest_actor = create_access_token(rest_id, UserRole.RESTAURANT, settings=self.settings)
        from app.core.security import decode_access_token

        auth_rest = decode_access_token(rest_actor, settings=self.settings)

        async def _cancel() -> None:
            async with self.session_factory() as session:
                await transition_order_status(
                    session,
                    auth_rest,
                    order.id,
                    UpdateOrderStatusRequest(status=OrderStatus.CANCELLED, reason="out of stock"),
                )

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_accept, _ = await asyncio.gather(
                self.client.post(
                    f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                    headers={"Authorization": f"Bearer {rider_tok}"},
                ),
                _cancel(),
            )

        self.assertIn(r_accept.status_code, (200, 409))
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == rider_id))
            ).scalar_one()
        # Regardless of winner, order is CANCELLED and rider capacity is 0 (no leak!).
        self.assertEqual(db_order.status, OrderStatus.CANCELLED)
        self.assertEqual(db_rider.active_order_count, 0)

    async def test_accept_and_list_succeed_without_redis(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = actors["riders"][0]["id"]
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        offer = await self._create_offer(order.id, uuid.UUID(rider_id))

        # Break get_redis_client to prove M6 does not depend on Redis availability.
        self.app.dependency_overrides[get_redis_client] = lambda: (_ for _ in ()).throw(
            RuntimeError("redis down")
        )
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            r_list = await self.client.get(
                f"/api/riders/{rider_id}/offers",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
            r_acc = await self.client.post(
                f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )

        self.assertEqual(r_list.status_code, 200)
        self.assertEqual(r_acc.status_code, 200)

    async def test_commit_failure_rolls_back_all_assignment_changes(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        offer = await self._create_offer(order.id, rider_id)

        class _FailingSession(AsyncSession):
            async def commit(self) -> None:
                raise RuntimeError("simulated commit drop")

        failing_factory = async_sessionmaker(
            bind=self.engine, class_=_FailingSession, expire_on_commit=False
        )

        async def _override_failing():
            async with failing_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_failing
        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            resp = await self.client.post(
                f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )

        self.assertEqual(resp.status_code, 500)
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_offer = (
                await session.execute(select(DispatchOffer).where(DispatchOffer.id == offer.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == rider_id))
            ).scalar_one()
            events = (
                await session.execute(
                    select(func.count(OrderEvent.id)).where(
                        OrderEvent.order_id == order.id,
                        OrderEvent.event_type == "dispatch.offer_accepted",
                    )
                )
            ).scalar_one()
        self.assertIsNone(db_order.rider_id)
        self.assertEqual(db_offer.status, DispatchOfferStatus.PENDING)
        self.assertEqual(db_rider.active_order_count, 0)
        self.assertEqual(events, 0)

    async def test_list_orders_earliest_expiring_and_excludes_inactive_offers(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        cust_id = uuid.UUID(actors["customers"][0]["id"])
        rest_id = uuid.UUID(actors["restaurants"][0]["id"])

        o_late = await self._create_ready_order(cust_id, rest_id)
        o_soon = await self._create_ready_order(cust_id, rest_id)
        o_expired = await self._create_ready_order(cust_id, rest_id)
        o_cancelled = await self._create_ready_order(cust_id, rest_id)

        off_late = await self._create_offer(o_late.id, rider_id, expires_in_seconds=60)
        off_soon = await self._create_offer(o_soon.id, rider_id, expires_in_seconds=20)
        await self._create_offer(o_expired.id, rider_id, expires_in_seconds=-5)
        await self._create_offer(
            o_cancelled.id, rider_id, expires_in_seconds=30, status=DispatchOfferStatus.CANCELLED
        )

        with patch("app.core.security.get_settings", return_value=self.settings):
            resp = await self.client.get(
                f"/api/riders/{rider_id}/offers",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
        self.assertEqual(resp.status_code, 200)
        ids = [o["offer_id"] for o in resp.json()["offers"]]
        self.assertEqual(ids, [str(off_soon.id), str(off_late.id)])

    async def test_capacity_two_active_two_rejects_and_leaves_unassigned(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        order = await self._create_ready_order(
            uuid.UUID(actors["customers"][0]["id"]),
            uuid.UUID(actors["restaurants"][0]["id"]),
        )
        offer = await self._create_offer(order.id, rider_id)
        async with self.session_factory() as session:
            rider = (await session.execute(select(Rider).where(Rider.id == rider_id))).scalar_one()
            rider.active_order_count = 2
            await session.commit()

        with (
            patch("app.core.security.get_settings", return_value=self.settings),
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
        ):
            resp = await self.client.post(
                f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                headers={"Authorization": f"Bearer {rider_tok}"},
            )
        self.assertEqual(resp.status_code, 409)
        self.assertEqual(resp.json()["error"]["code"], "RIDER_CAPACITY_FULL")
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == rider_id))
            ).scalar_one()
        self.assertIsNone(db_order.rider_id)
        self.assertEqual(db_rider.active_order_count, 2)

    async def test_repeated_cancel_and_accept_race_rounds(self) -> None:
        actors = await self._seed_eval_actors(riders=1, capacity=2)
        rider_id = uuid.UUID(actors["riders"][0]["id"])
        rider_tok = actors["riders"][0]["token"]
        rest_id = actors["restaurants"][0]["id"]
        cust_id = uuid.UUID(actors["customers"][0]["id"])
        from app.core.security import decode_access_token

        auth_rest = decode_access_token(
            create_access_token(rest_id, UserRole.RESTAURANT, settings=self.settings),
            settings=self.settings,
        )
        for _ in range(3):
            order = await self._create_ready_order(cust_id, uuid.UUID(rest_id))
            offer = await self._create_offer(order.id, rider_id)

            async def _cancel(target_id: uuid.UUID = order.id) -> None:
                async with self.session_factory() as session:
                    await transition_order_status(
                        session,
                        auth_rest,
                        target_id,
                        UpdateOrderStatusRequest(status=OrderStatus.CANCELLED, reason="race"),
                    )

            with (
                patch("app.core.security.get_settings", return_value=self.settings),
                patch("app.modules.riders.service.get_settings", return_value=self.settings),
            ):
                r_acc, _ = await asyncio.gather(
                    self.client.post(
                        f"/api/riders/{rider_id}/offers/{offer.id}/accept",
                        headers={"Authorization": f"Bearer {rider_tok}"},
                    ),
                    _cancel(),
                )
            self.assertIn(r_acc.status_code, (200, 409))
            async with self.session_factory() as session:
                db_order = (
                    await session.execute(select(Order).where(Order.id == order.id))
                ).scalar_one()
                db_rider = (
                    await session.execute(select(Rider).where(Rider.id == rider_id))
                ).scalar_one()
            self.assertEqual(db_order.status, OrderStatus.CANCELLED)
            self.assertEqual(db_rider.active_order_count, 0)
