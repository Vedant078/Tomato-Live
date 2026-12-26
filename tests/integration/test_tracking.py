"""Live PostgreSQL 16 + Redis 7 integration tests for M7 SSE live order tracking.

Runs when both TEST_DATABASE_URL and TEST_REDIS_URL are set. Cleans up all test data.
"""

from __future__ import annotations

import asyncio
import json
import os
import unittest
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import patch

import httpx
from redis.asyncio import Redis
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import UserRole, create_access_token, decode_access_token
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
from app.modules.orders.schemas import UpdateOrderStatusRequest
from app.modules.orders.service import transition_order_status
from app.modules.orders.tracking import (
    build_tracking_snapshot,
    stream_order_tracking,
    tracking_channel,
)
from app.modules.riders.schemas import RiderLocationUpdateRequest
from app.modules.riders.service import accept_rider_offer, update_rider_heartbeat
from app.redis_client.client import get_redis_client
from app.redis_client.geo import remove_rider_location

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")


def _parse_sse_frame(raw: str) -> tuple[str | None, str, dict]:
    ev_id: str | None = None
    name = ""
    data: dict = {}
    for line in raw.strip().split("\n"):
        if line.startswith("id: "):
            ev_id = line[4:]
        elif line.startswith("event: "):
            name = line[7:]
        elif line.startswith("data: "):
            data = json.loads(line[6:])
    return ev_id, name, data


class _ControllableRequest:
    def __init__(self) -> None:
        self.disconnected = False

    async def is_disconnected(self) -> bool:
        return self.disconnected


@unittest.skipUnless(
    TEST_DATABASE_URL and TEST_REDIS_URL,
    "Set TEST_DATABASE_URL and TEST_REDIS_URL to run M7 tracking integration tests",
)
class TestTrackingIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.redis_client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.settings = Settings(
            _env_file=None,
            jwt_secret="integration-test-jwt-secret-for-m7-tracking",
            rider_offline_threshold_seconds=60,
            tracking_heartbeat_seconds=10.0,
            tracking_reconcile_seconds=0.3,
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
                    Actor(id=self.cust_id, role=UserRole.CUSTOMER, name="Track Cust"),
                    Actor(id=self.other_cust_id, role=UserRole.CUSTOMER, name="Other Cust"),
                    Actor(id=self.rest_id, role=UserRole.RESTAURANT, name="Track Rest"),
                    Actor(id=self.rider_id, role=UserRole.RIDER, name="Track Rider"),
                    Actor(id=self.other_rider_id, role=UserRole.RIDER, name="Other Rider"),
                    Actor(id=self.admin_id, role=UserRole.ADMIN, name="Track Admin"),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(id=self.rest_id, name="Track Kitchen", lat=12.9716, lng=77.5946)
            )
            session.add_all(
                [
                    Rider(
                        id=self.rider_id,
                        capacity=2,
                        active_order_count=0,
                        is_online=True,
                        last_lat=12.9716,
                        last_lng=77.5946,
                        last_seen_at=now,
                    ),
                    Rider(
                        id=self.other_rider_id,
                        capacity=2,
                        active_order_count=0,
                        is_online=True,
                        last_lat=12.9999,
                        last_lng=77.6999,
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
        self.app.dependency_overrides[get_redis_client] = lambda: self.redis_client
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()
        try:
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

    async def _create_order(
        self,
        *,
        status: OrderStatus = OrderStatus.PLACED,
        payment_status: PaymentStatus = PaymentStatus.SUCCEEDED,
        rider_id: uuid.UUID | None = None,
    ) -> Order:
        order = Order(
            id=uuid.uuid4(),
            customer_id=self.cust_id,
            restaurant_id=self.rest_id,
            rider_id=rider_id,
            status=status,
            payment_status=payment_status,
            total=Decimal("180.00"),
            items=[],
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            delivery_lat=12.9800,
            delivery_lng=77.6000,
        )
        self._order_ids.append(order.id)
        async with self.session_factory() as session:
            session.add(order)
            await session.commit()
        return order

    async def _create_offer(self, order_id: uuid.UUID, rider_id: uuid.UUID) -> DispatchOffer:
        from datetime import timedelta

        now = datetime.now(tz=UTC)
        offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order_id,
            rider_id=rider_id,
            status=DispatchOfferStatus.PENDING,
            distance_km=0.1,
            attempt_number=1,
            created_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        async with self.session_factory() as session:
            session.add(offer)
            await session.commit()
        return offer

    async def test_sse_headers_snapshot_status_assignment_location_and_terminal(self) -> None:
        order = await self._create_order(status=OrderStatus.READY)
        offer = await self._create_offer(order.id, self.rider_id)
        actor = decode_access_token(self.cust_tok, settings=self.settings)
        rider_actor = decode_access_token(self.rider_tok, settings=self.settings)
        req = _ControllableRequest()

        gen = stream_order_tracking(
            order_id=order.id,
            actor=actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: self.redis_client,
            request=req,  # type: ignore[arg-type]
            heartbeat_seconds=10.0,
            reconcile_seconds=5.0,
        )
        # 1. Initial snapshot (unassigned READY).
        _, ev_name, snap = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "snapshot")
        self.assertEqual(snap["status"], "READY")
        self.assertIsNone(snap["rider"])

        # 2. Rider accepts offer (M6) -> live order.updated with assigned rider.
        async with self.session_factory() as session:
            await accept_rider_offer(
                session, rider_actor, self.rider_id, offer.id, redis_client=self.redis_client
            )
        _, ev_name, data = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "order.updated")
        self.assertEqual(data["rider"]["id"], str(self.rider_id))

        # 3. Assigned rider updates location (M4) -> live rider.location event.
        async with self.session_factory() as session:
            await update_rider_heartbeat(
                session,
                self.redis_client,
                rider_actor,
                self.rider_id,
                RiderLocationUpdateRequest(lat=12.9760, lng=77.5980),
            )
        _, ev_name, data = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "rider.location")
        self.assertAlmostEqual(data["rider"]["location"]["lat"], 12.9760, places=4)
        self.assertNotIn(str(self.other_rider_id), str(data))

        # 4. Transition to DELIVERED (M3) -> emits terminal update and closes stream.
        async with self.session_factory() as session:
            await transition_order_status(
                session,
                rider_actor,
                order.id,
                UpdateOrderStatusRequest(status=OrderStatus.PICKED_UP),
                redis_client=self.redis_client,
            )
        _, ev_name, data = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "order.updated")
        self.assertEqual(data["status"], "PICKED_UP")

        async with self.session_factory() as session:
            await transition_order_status(
                session,
                rider_actor,
                order.id,
                UpdateOrderStatusRequest(status=OrderStatus.DELIVERED),
                redis_client=self.redis_client,
            )
        _, ev_name, data = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "order.updated")
        self.assertEqual(data["status"], "DELIVERED")
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(gen.__anext__(), timeout=3)

    async def test_missed_pubsub_recovered_by_pg_reconciliation(self) -> None:
        order = await self._create_order(status=OrderStatus.PLACED)
        actor = decode_access_token(self.cust_tok, settings=self.settings)
        rest_actor = decode_access_token(self.rest_tok, settings=self.settings)
        req = _ControllableRequest()

        gen = stream_order_tracking(
            order_id=order.id,
            actor=actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: self.redis_client,
            request=req,  # type: ignore[arg-type]
            heartbeat_seconds=10.0,
            reconcile_seconds=0.2,
        )
        _, ev_name, snap = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "snapshot")
        self.assertEqual(snap["status"], "PLACED")

        # Update status WITHOUT publishing to Redis (simulating dropped Pub/Sub message).
        async with self.session_factory() as session:
            await transition_order_status(
                session,
                rest_actor,
                order.id,
                UpdateOrderStatusRequest(status=OrderStatus.ACCEPTED),
                redis_client=None,
            )
        _, ev_name, updated = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(ev_name, "order.updated")
        self.assertEqual(updated["status"], "ACCEPTED")
        await gen.aclose()

    async def test_multiple_subscribers_and_multiple_orders_for_same_rider(self) -> None:
        o1 = await self._create_order(status=OrderStatus.READY, rider_id=self.rider_id)
        o2 = await self._create_order(status=OrderStatus.PICKED_UP, rider_id=self.rider_id)
        cust_actor = decode_access_token(self.cust_tok, settings=self.settings)
        rider_actor = decode_access_token(self.rider_tok, settings=self.settings)
        req = _ControllableRequest()

        g1a = stream_order_tracking(
            order_id=o1.id,
            actor=cust_actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: self.redis_client,
            request=req,  # type: ignore[arg-type]
            reconcile_seconds=5.0,
        )
        g1b = stream_order_tracking(
            order_id=o1.id,
            actor=cust_actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: self.redis_client,
            request=req,  # type: ignore[arg-type]
            reconcile_seconds=5.0,
        )
        g2 = stream_order_tracking(
            order_id=o2.id,
            actor=cust_actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: self.redis_client,
            request=req,  # type: ignore[arg-type]
            reconcile_seconds=5.0,
        )
        # Drain initial snapshots.
        for g in (g1a, g1b, g2):
            _, name, _ = _parse_sse_frame(await asyncio.wait_for(g.__anext__(), timeout=3))
            self.assertEqual(name, "snapshot")

        # One rider ping notifies BOTH subscribers on o1 AND subscriber on o2.
        async with self.session_factory() as session:
            await update_rider_heartbeat(
                session,
                self.redis_client,
                rider_actor,
                self.rider_id,
                RiderLocationUpdateRequest(lat=12.9788, lng=77.5999),
            )
        for g in (g1a, g1b, g2):
            _, name, data = _parse_sse_frame(await asyncio.wait_for(g.__anext__(), timeout=3))
            self.assertEqual(name, "rider.location")
            self.assertAlmostEqual(data["rider"]["location"]["lat"], 12.9788, places=4)
            await g.aclose()

    async def test_redis_unavailable_falls_back_to_pg_reconciliation(self) -> None:
        order = await self._create_order(status=OrderStatus.PLACED)
        cust_actor = decode_access_token(self.cust_tok, settings=self.settings)
        rest_actor = decode_access_token(self.rest_tok, settings=self.settings)
        req = _ControllableRequest()

        gen = stream_order_tracking(
            order_id=order.id,
            actor=cust_actor,
            actor_id=self.cust_id,
            session_factory=self.session_factory,
            redis_client_provider=lambda: None,
            request=req,  # type: ignore[arg-type]
            heartbeat_seconds=10.0,
            reconcile_seconds=0.2,
            resubscribe_backoff_seconds=5.0,
        )
        _, name, snap = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(name, "snapshot")
        self.assertEqual(snap["status"], "PLACED")

        async with self.session_factory() as session:
            await transition_order_status(
                session,
                rest_actor,
                order.id,
                UpdateOrderStatusRequest(status=OrderStatus.ACCEPTED),
                redis_client=None,
            )
        _, name, updated = _parse_sse_frame(await asyncio.wait_for(gen.__anext__(), timeout=3))
        self.assertEqual(name, "order.updated")
        self.assertEqual(updated["status"], "ACCEPTED")
        await gen.aclose()

    async def test_http_endpoint_auth_headers_and_terminal_reconnect(self) -> None:
        order = await self._create_order(status=OrderStatus.DELIVERED, rider_id=self.rider_id)
        with patch("app.core.security.get_settings", return_value=self.settings):
            # Denied actors fail BEFORE streaming starts.
            r_other_cust = await self.client.get(
                f"/api/orders/{order.id}/track",
                headers={"Authorization": f"Bearer {self.other_cust_tok}"},
            )
            r_other_rider = await self.client.get(
                f"/api/orders/{order.id}/track",
                headers={"Authorization": f"Bearer {self.other_rider_tok}"},
            )
            self.assertEqual(r_other_cust.status_code, 403)
            self.assertEqual(r_other_rider.status_code, 403)

            # Allowed actors receive SSE snapshot with proper headers.
            for tok in (self.cust_tok, self.rest_tok, self.rider_tok, self.admin_tok):
                resp = await self.client.get(
                    f"/api/orders/{order.id}/track",
                    headers={"Authorization": f"Bearer {tok}"},
                )
                self.assertEqual(resp.status_code, 200)
                self.assertTrue(resp.headers["content-type"].startswith("text/event-stream"))
                self.assertIn("no-cache", resp.headers["cache-control"])
                self.assertEqual(resp.headers["x-accel-buffering"], "no")
                _, name, data = _parse_sse_frame(resp.text)
                self.assertEqual(name, "snapshot")
                self.assertEqual(data["status"], "DELIVERED")
                self.assertEqual(data["rider"]["id"], str(self.rider_id))

        # Verify disconnect unsubscribes cleanly (no residual Pub/Sub subscribers).
        numsub = await self.redis_client.pubsub_numsub(tracking_channel(order.id))
        self.assertEqual(dict(numsub).get(tracking_channel(order.id), 0), 0)

        # Verify build_tracking_snapshot directly against real PG.
        cust_actor = decode_access_token(self.cust_tok, settings=self.settings)
        async with self.session_factory() as session:
            snap = await build_tracking_snapshot(
                session, order.id, actor=cust_actor, actor_id=self.cust_id
            )
        self.assertNotIn("customer_id", snap)
