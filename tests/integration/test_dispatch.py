"""Live PostgreSQL 16 + Redis 7 integration tests for M5 hybrid dispatch engine.

Runs when both TEST_DATABASE_URL and TEST_REDIS_URL are set. Cleans up all test data.
"""

from __future__ import annotations

import asyncio
import json
import os
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from redis.asyncio import Redis
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.core.security import UserRole
from app.db.models import (
    Actor,
    DispatchOffer,
    DispatchOutbox,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.modules.dispatch.outbox import publish_outbox_batch
from app.modules.dispatch.service import (
    DISPATCH_CYCLE_COOLDOWN_SECONDS,
    dispatch_order,
    expire_overdue_offers,
    haversine_km,
    reconcile_ready_orders,
)
from app.redis_client.client import RedisUnavailableError
from app.redis_client.geo import remove_rider_location, update_rider_location
from app.redis_client.queue import (
    DISPATCH_QUEUE_KEY,
    DISPATCH_RETRY_ZSET_KEY,
    pop_dispatch_job,
    promote_due_retries,
    schedule_dispatch_retry,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")

PICKUP_LAT = 12.9716
PICKUP_LNG = 77.5946


@unittest.skipUnless(
    TEST_DATABASE_URL and TEST_REDIS_URL,
    "Set TEST_DATABASE_URL and TEST_REDIS_URL to run dispatch integration tests",
)
class TestDispatchIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.session_factory = async_sessionmaker(
            bind=self.engine, class_=AsyncSession, expire_on_commit=False
        )
        self.redis_client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        self.settings = Settings(
            _env_file=None,
            dispatch_offer_timeout_seconds=30,
            rider_offline_threshold_seconds=60,
        )

        self._actor_ids: list[uuid.UUID] = []
        self._rider_ids: list[uuid.UUID] = []
        self._restaurant_ids: list[uuid.UUID] = []
        self._order_ids: list[uuid.UUID] = []

        self.customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        self._actor_ids.extend([self.customer_id, self.restaurant_id])
        self._restaurant_ids.append(self.restaurant_id)

        async with self.session_factory() as session:
            session.add_all(
                [
                    Actor(id=self.customer_id, role=UserRole.CUSTOMER, name="Dispatch Cust"),
                    Actor(id=self.restaurant_id, role=UserRole.RESTAURANT, name="Dispatch Rest"),
                ]
            )
            await session.flush()
            session.add(
                Restaurant(
                    id=self.restaurant_id,
                    name="Dispatch Test Kitchen",
                    lat=PICKUP_LAT,
                    lng=PICKUP_LNG,
                )
            )
            await session.commit()

        await self.redis_client.delete(DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET_KEY)

    async def asyncTearDown(self) -> None:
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

    async def _create_order(
        self,
        *,
        status: OrderStatus = OrderStatus.READY,
        with_outbox: bool = False,
        rider_id: uuid.UUID | None = None,
        pickup_lat: float = PICKUP_LAT,
        pickup_lng: float = PICKUP_LNG,
    ) -> Order:
        order = Order(
            id=uuid.uuid4(),
            customer_id=self.customer_id,
            restaurant_id=self.restaurant_id,
            rider_id=rider_id,
            status=status,
            payment_status=PaymentStatus.SUCCEEDED,
            total=Decimal("199.50"),
            items=[{"name": "Biryani", "price": "199.50", "quantity": 1}],
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            delivery_lat=pickup_lat,
            delivery_lng=pickup_lng,
            ready_at=datetime.now(tz=UTC) if status == OrderStatus.READY else None,
        )
        self._order_ids.append(order.id)
        async with self.session_factory() as session:
            session.add(order)
            await session.flush()
            if with_outbox:
                session.add(DispatchOutbox(order_id=order.id, published=False))
            await session.commit()
        return order

    async def _create_rider(
        self,
        *,
        rider_id: uuid.UUID | None = None,
        lat: float = PICKUP_LAT,
        lng: float = PICKUP_LNG,
        capacity: int = 2,
        active_order_count: int = 0,
        is_online: bool = True,
        last_seen_at: datetime | None = None,
        seed_geo: bool = True,
        redis_lat: float | None = None,
        redis_lng: float | None = None,
    ) -> Rider:
        now = datetime.now(tz=UTC)
        seen = now if last_seen_at is None else last_seen_at
        rid = rider_id or uuid.uuid4()
        self._actor_ids.append(rid)
        self._rider_ids.append(rid)

        rider = Rider(
            id=rid,
            capacity=capacity,
            active_order_count=active_order_count,
            is_online=is_online,
            last_lat=lat,
            last_lng=lng,
            last_seen_at=seen,
        )
        async with self.session_factory() as session:
            session.add(Actor(id=rid, role=UserRole.RIDER, name=f"Rider {str(rid)[:6]}"))
            await session.flush()
            session.add(rider)
            await session.commit()

        if seed_geo:
            await update_rider_location(
                self.redis_client,
                rid,
                lat if redis_lat is None else redis_lat,
                lng if redis_lng is None else redis_lng,
                timestamp=seen.timestamp(),
            )
        return rider

    async def _bulk_seed_ineligible(
        self,
        count: int,
        *,
        now: datetime,
        colocated: bool = False,
        seed_geo: bool = False,
    ) -> None:
        actors: list[Actor] = []
        riders: list[Rider] = []
        geo_entries: list[tuple[uuid.UUID, float, float, float]] = []

        for idx in range(count):
            rid = uuid.uuid4()
            self._actor_ids.append(rid)
            self._rider_ids.append(rid)
            lat = PICKUP_LAT if colocated else PICKUP_LAT + (idx + 1) * 0.00001
            lng = PICKUP_LNG
            is_online = idx % 3 != 0
            seen = now - timedelta(seconds=61) if idx % 3 == 1 else now
            active = 2 if idx % 3 == 2 else 0
            actors.append(Actor(id=rid, role=UserRole.RIDER, name=f"B{idx}"))
            riders.append(
                Rider(
                    id=rid,
                    capacity=2,
                    active_order_count=active,
                    is_online=is_online,
                    last_lat=lat,
                    last_lng=lng,
                    last_seen_at=seen,
                )
            )
            if seed_geo:
                geo_entries.append((rid, lat, lng, seen.timestamp()))

        async with self.session_factory() as session:
            session.add_all(actors)
            await session.flush()
            session.add_all(riders)
            await session.commit()

        if geo_entries:
            for rid, lat, lng, ts in geo_entries:
                await update_rider_location(self.redis_client, rid, lat, lng, timestamp=ts)

    # --- A. Dense-cluster, disagreement, missing-from-Redis, Redis outage ---

    async def test_over_1000_ineligible_riders_finds_eligible_rider(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        await self._bulk_seed_ineligible(1050, now=now, colocated=False, seed_geo=False)
        eligible = await self._create_rider(
            lat=PICKUP_LAT + 0.015, lng=PICKUP_LNG, capacity=2, active_order_count=1,
            last_seen_at=now, seed_geo=False,
        )

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, eligible.id)
        async with self.session_factory() as session:
            db_order = (
                await session.execute(select(Order).where(Order.id == order.id))
            ).scalar_one()
            db_rider = (
                await session.execute(select(Rider).where(Rider.id == eligible.id))
            ).scalar_one()
        self.assertIsNone(db_order.rider_id)
        self.assertEqual(db_rider.active_order_count, 1)

    async def test_colocated_over_1000_ineligible_finds_colocated_eligible(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        await self._bulk_seed_ineligible(1200, now=now, colocated=True, seed_geo=False)
        colocated_free = await self._create_rider(
            lat=PICKUP_LAT, lng=PICKUP_LNG, last_seen_at=now, seed_geo=False
        )

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, colocated_free.id)
        self.assertEqual(offer.distance_km, 0.0)

    async def test_dense_cluster_selects_51st_eligible_rider_beyond_redis_batch(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        await self._bulk_seed_ineligible(50, now=now, colocated=False, seed_geo=True)
        rider_51 = await self._create_rider(
            lat=PICKUP_LAT + 51 * 0.0001, lng=PICKUP_LNG, capacity=2, active_order_count=1,
            last_seen_at=now,
        )
        await self._create_rider(
            lat=PICKUP_LAT + 0.045, lng=PICKUP_LNG, last_seen_at=now
        )

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, rider_51.id)

    async def test_redis_pg_coordinate_disagreement_uses_pg_truth(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        # Redis claims rA is 0.05 km away, but PostgreSQL places rA at ~2.5 km.
        await self._create_rider(
            lat=PICKUP_LAT + 0.022, lng=PICKUP_LNG,
            redis_lat=PICKUP_LAT + 0.0005, redis_lng=PICKUP_LNG,
            last_seen_at=now,
        )
        # Redis claims rB is ~2.0 km away, but PostgreSQL places rB at ~0.5 km.
        r_b = await self._create_rider(
            lat=PICKUP_LAT + 0.0045, lng=PICKUP_LNG,
            redis_lat=PICKUP_LAT + 0.018, redis_lng=PICKUP_LNG,
            last_seen_at=now,
        )

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, r_b.id)

    async def test_rider_missing_from_redis_geo_still_discovered_in_pg(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        # Farther rider present in Redis GEO.
        await self._create_rider(lat=PICKUP_LAT + 0.015, lng=PICKUP_LNG, last_seen_at=now)
        # Closer rider missing from Redis GEO entirely.
        closer_pg_only = await self._create_rider(
            lat=PICKUP_LAT + 0.001, lng=PICKUP_LNG, last_seen_at=now, seed_geo=False
        )

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, closer_pg_only.id)

    async def test_redis_unavailable_falls_back_to_pg_and_creates_offer(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        rider = await self._create_rider(lat=PICKUP_LAT + 0.002, lng=PICKUP_LNG, last_seen_at=now)

        with patch(
            "app.modules.dispatch.service.find_nearby_riders",
            new=AsyncMock(side_effect=RedisUnavailableError()),
        ):
            async with self.session_factory() as session:
                offer = await dispatch_order(
                    session, self.redis_client, order.id, now=now, settings=self.settings
                )

        assert offer is not None
        self.assertEqual(offer.rider_id, rider.id)

    async def test_no_eligible_rider_in_any_radius_schedules_retry(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        await self._bulk_seed_ineligible(60, now=now, colocated=False, seed_geo=False)
        # Eligible rider outside 15 km outer radius (~20 km north).
        await self._create_rider(lat=PICKUP_LAT + 0.18, lng=PICKUP_LNG, last_seen_at=now)

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        self.assertIsNone(offer)
        self.assertEqual(await self.redis_client.zcard(DISPATCH_RETRY_ZSET_KEY), 1)

    # --- B. Ordering, tie-break, radii, antimeridian, high latitude ---

    async def test_deterministic_uuid_tie_breaking(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        id_low, id_high = sorted([uuid.uuid4(), uuid.uuid4()])
        await self._create_rider(rider_id=id_high, lat=PICKUP_LAT, lng=PICKUP_LNG, last_seen_at=now)
        await self._create_rider(rider_id=id_low, lat=PICKUP_LAT, lng=PICKUP_LNG, last_seen_at=now)

        async with self.session_factory() as session:
            offer = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, id_low)

    async def test_radius_expansion_6km_10km_and_15km_boundary(self) -> None:
        now = datetime.now(tz=UTC)
        # 6 km ring (~5 km north)
        order_6 = await self._create_order()
        r_6 = await self._create_rider(lat=PICKUP_LAT + 0.045, lng=PICKUP_LNG, last_seen_at=now)
        async with self.session_factory() as session:
            off_6 = await dispatch_order(
                session, self.redis_client, order_6.id, now=now, settings=self.settings
            )
        assert off_6 is not None
        self.assertEqual(off_6.rider_id, r_6.id)
        self.assertGreater(off_6.distance_km, 3.0)
        self.assertLessEqual(off_6.distance_km, 6.0)

        # Remove r_6 and test 10 km ring (~8.5 km)
        async with self.session_factory() as session:
            r_6_db = (await session.execute(select(Rider).where(Rider.id == r_6.id))).scalar_one()
            r_6_db.is_online = False
            await session.commit()
        r_10 = await self._create_rider(lat=PICKUP_LAT + 0.076, lng=PICKUP_LNG, last_seen_at=now)
        order_10 = await self._create_order()
        async with self.session_factory() as session:
            off_10 = await dispatch_order(
                session, self.redis_client, order_10.id, now=now, settings=self.settings
            )
        assert off_10 is not None
        self.assertEqual(off_10.rider_id, r_10.id)
        self.assertGreater(off_10.distance_km, 6.0)
        self.assertLessEqual(off_10.distance_km, 10.0)

        # Disable r_10 and test exact 15 km outer boundary
        async with self.session_factory() as session:
            r_10_db = (await session.execute(select(Rider).where(Rider.id == r_10.id))).scalar_one()
            r_10_db.is_online = False
            await session.commit()
        # ~14.95 km north -> included; ~15.2 km north -> excluded.
        r_15_in = await self._create_rider(
            lat=PICKUP_LAT + 0.1344, lng=PICKUP_LNG, last_seen_at=now
        )
        await self._create_rider(lat=PICKUP_LAT + 0.1367, lng=PICKUP_LNG, last_seen_at=now)
        self.assertLessEqual(
            haversine_km(PICKUP_LAT, PICKUP_LNG, PICKUP_LAT + 0.1344, PICKUP_LNG), 15.0
        )
        self.assertGreater(
            haversine_km(PICKUP_LAT, PICKUP_LNG, PICKUP_LAT + 0.1367, PICKUP_LNG), 15.0
        )
        order_15 = await self._create_order()
        async with self.session_factory() as session:
            off_15 = await dispatch_order(
                session, self.redis_client, order_15.id, now=now, settings=self.settings
            )
        assert off_15 is not None
        self.assertEqual(off_15.rider_id, r_15_in.id)

    async def test_antimeridian_and_high_latitude_dispatch(self) -> None:
        now = datetime.now(tz=UTC)
        # Across ±180° (~2.22 km apart at equator).
        order_am = await self._create_order(pickup_lat=0.0, pickup_lng=179.99)
        rider_am = await self._create_rider(lat=0.0, lng=-179.99, last_seen_at=now)
        async with self.session_factory() as session:
            off_am = await dispatch_order(
                session, self.redis_client, order_am.id, now=now, settings=self.settings
            )
        assert off_am is not None
        self.assertEqual(off_am.rider_id, rider_am.id)
        self.assertLess(off_am.distance_km, 3.0)

        # High latitude within Redis GEO Web Mercator range (85.0°N).
        order_hi = await self._create_order(pickup_lat=85.0, pickup_lng=10.0)
        rider_hi = await self._create_rider(lat=85.01, lng=10.05, last_seen_at=now)
        async with self.session_factory() as session:
            off_hi = await dispatch_order(
                session, self.redis_client, order_hi.id, now=now, settings=self.settings
            )
        assert off_hi is not None
        self.assertEqual(off_hi.rider_id, rider_hi.id)
        self.assertLess(off_hi.distance_km, 3.0)

    # --- C. Outbox, concurrency, expiry, retry, reconciliation, cancellation ---

    async def test_outbox_publish_and_redis_failure_recovery(self) -> None:
        order = await self._create_order(with_outbox=True)
        with (
            patch(
                "app.modules.dispatch.outbox.enqueue_dispatch_job",
                new=AsyncMock(side_effect=RedisUnavailableError()),
            ),
            self.assertRaises(RedisUnavailableError),
        ):
            async with self.session_factory() as session:
                await publish_outbox_batch(session, self.redis_client)

        async with self.session_factory() as session:
            row = (
                await session.execute(
                    select(DispatchOutbox).where(DispatchOutbox.order_id == order.id)
                )
            ).scalar_one()
        self.assertFalse(row.published)

        async with self.session_factory() as session:
            published = await publish_outbox_batch(session, self.redis_client)
        self.assertEqual(published, 1)
        self.assertEqual(await pop_dispatch_job(self.redis_client, timeout_seconds=1), order.id)

    async def test_concurrent_outbox_publishers_skip_locked_no_duplicates(self) -> None:
        orders = [await self._create_order(with_outbox=True) for _ in range(5)]

        async def _run_pub() -> int:
            async with self.session_factory() as session:
                return await publish_outbox_batch(session, self.redis_client, batch_size=2)

        results = await asyncio.gather(_run_pub(), _run_pub(), _run_pub())
        self.assertEqual(sum(results), 5)

        seen_ids: list[uuid.UUID] = []
        while (item := await pop_dispatch_job(self.redis_client, timeout_seconds=1)) is not None:
            seen_ids.append(item)
        self.assertEqual(set(seen_ids), {o.id for o in orders})

    async def test_concurrent_dispatch_creates_exactly_one_pending_offer(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        await self._bulk_seed_ineligible(50, now=now, colocated=False, seed_geo=True)
        rider_51 = await self._create_rider(
            lat=PICKUP_LAT + 51 * 0.0001, lng=PICKUP_LNG, last_seen_at=now
        )
        await self._create_rider(
            lat=PICKUP_LAT + 52 * 0.0001, lng=PICKUP_LNG, last_seen_at=now
        )

        async def _attempt() -> DispatchOffer | None:
            async with self.session_factory() as session:
                return await dispatch_order(
                    session, self.redis_client, order.id, now=now, settings=self.settings
                )

        results = await asyncio.gather(*[_attempt() for _ in range(8)])
        created = [res for res in results if res is not None]
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0].rider_id, rider_51.id)
        # Duplicate delivery is a no-op.
        self.assertIsNone(await _attempt())

    async def test_expiry_retry_cooldown_and_reconcile_backoff_preserved(self) -> None:
        order = await self._create_order()
        now = datetime.now(tz=UTC)
        r1 = await self._create_rider(lat=PICKUP_LAT + 0.001, lng=PICKUP_LNG, last_seen_at=now)

        # Attempt 1 -> r1.
        async with self.session_factory() as session:
            offer1 = await dispatch_order(
                session, self.redis_client, order.id, now=now, settings=self.settings
            )
        assert offer1 is not None
        self.assertEqual(offer1.rider_id, r1.id)
        self.assertEqual(offer1.expires_at - offer1.created_at, timedelta(seconds=30))

        # Expire after 31s; with only r1 present, retry backs off (10s) and cooldown blocks r1.
        t_exp = now + timedelta(seconds=31)
        async with self.session_factory() as session:
            self.assertEqual(await expire_overdue_offers(session, self.redis_client, now=t_exp), 1)
        self.assertEqual(await pop_dispatch_job(self.redis_client, timeout_seconds=1), order.id)

        async with self.session_factory() as session:
            self.assertIsNone(
                await dispatch_order(
                    session, self.redis_client, order.id, now=t_exp, settings=self.settings
                )
            )

        # Reconcile must NOT overwrite the existing 10s backoff deadline in Redis.
        member = json.dumps({"order_id": str(order.id)}, separators=(",", ":"))
        score_before = await self.redis_client.zscore(DISPATCH_RETRY_ZSET_KEY, member)
        assert score_before is not None
        async with self.session_factory() as session:
            await reconcile_ready_orders(
                session, self.redis_client, now=t_exp + timedelta(seconds=6)
            )
        score_after = await self.redis_client.zscore(DISPATCH_RETRY_ZSET_KEY, member)
        self.assertEqual(score_after, score_before)

        # After 60s cooldown, r1 becomes eligible again with attempt_number=2.
        t_cool = t_exp + timedelta(seconds=DISPATCH_CYCLE_COOLDOWN_SECONDS)
        async with self.session_factory() as session:
            r1_db = (await session.execute(select(Rider).where(Rider.id == r1.id))).scalar_one()
            r1_db.last_seen_at = t_cool
            await session.commit()
        async with self.session_factory() as session:
            offer2 = await dispatch_order(
                session, self.redis_client, order.id, now=t_cool, settings=self.settings
            )
        assert offer2 is not None
        self.assertEqual(offer2.rider_id, r1.id)
        self.assertEqual(offer2.attempt_number, 2)

    async def test_reconcile_recovers_wiped_queue_and_ignores_cancelled(self) -> None:
        order_ready = await self._create_order(status=OrderStatus.READY)
        order_cancelled = await self._create_order(status=OrderStatus.CANCELLED)
        now = datetime.now(tz=UTC)
        await self._create_rider(lat=PICKUP_LAT, lng=PICKUP_LNG, last_seen_at=now)

        await schedule_dispatch_retry(
            self.redis_client, order_ready.id, delay_seconds=0, now=now.timestamp() - 1
        )
        self.assertEqual(await promote_due_retries(self.redis_client, now=now.timestamp()), 1)
        self.assertEqual(
            await pop_dispatch_job(self.redis_client, timeout_seconds=1), order_ready.id
        )

        # Wipe Redis completely and reconcile.
        await self.redis_client.delete(DISPATCH_QUEUE_KEY, DISPATCH_RETRY_ZSET_KEY)
        async with self.session_factory() as session:
            reconciled = await reconcile_ready_orders(session, self.redis_client, now=now)
        self.assertGreaterEqual(reconciled, 1)
        self.assertGreaterEqual(
            await promote_due_retries(self.redis_client, now=now.timestamp() + 1), 1
        )
        popped_ids: list[uuid.UUID] = []
        while (item := await pop_dispatch_job(self.redis_client, timeout_seconds=1)) is not None:
            popped_ids.append(item)
        self.assertIn(order_ready.id, popped_ids)
        self.assertNotIn(order_cancelled.id, popped_ids)

        # Cancelled / non-READY orders never receive offers.
        async with self.session_factory() as session:
            self.assertIsNone(
                await dispatch_order(
                    session, self.redis_client, order_cancelled.id, now=now, settings=self.settings
                )
            )
