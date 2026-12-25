"""Unit tests for M5 dispatch queue, outbox publisher, hybrid dispatch service, and worker."""

from __future__ import annotations

import json
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.db.models import (
    DispatchOffer,
    DispatchOfferStatus,
    DispatchOutbox,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Rider,
)
from app.modules.dispatch.outbox import publish_outbox_batch
from app.modules.dispatch.service import (
    DISPATCH_CYCLE_COOLDOWN_SECONDS,
    DISPATCH_RETRY_BASE_SECONDS,
    DISPATCH_RETRY_MAX_SECONDS,
    _bounding_box_conditions,
    _compute_retry_delay_seconds,
    _coords_match_redis,
    _is_offer_uniqueness_conflict,
    _probe_redis_fast_path,
    _try_lock_and_create_offer,
    dispatch_order,
    expire_overdue_offers,
    haversine_km,
    reconcile_ready_orders,
)
from app.modules.dispatch.worker import DispatchWorker
from app.redis_client.client import RedisUnavailableError
from app.redis_client.geo import NearbyRider
from app.redis_client.queue import (
    DISPATCH_QUEUE_KEY,
    DISPATCH_RETRY_ZSET_KEY,
    enqueue_dispatch_job,
    pop_dispatch_job,
    promote_due_retries,
    schedule_dispatch_retry,
)


def _scalar_result(value: object) -> MagicMock:
    result = MagicMock()
    result.scalar_one_or_none.return_value = value
    result.scalar_one.return_value = value
    return result


def _scalars_result(values: list[object]) -> MagicMock:
    result = MagicMock()
    scalars = MagicMock()
    scalars.all.return_value = values
    result.scalars.return_value = scalars
    return result


def _first_result(row: tuple[object, ...] | None) -> MagicMock:
    result = MagicMock()
    result.first.return_value = row
    return result


def _rows_result(rows: list[tuple[object, ...]]) -> MagicMock:
    result = MagicMock()
    result.all.return_value = rows
    return result


def _make_order(
    *,
    status: OrderStatus = OrderStatus.READY,
    rider_id: uuid.UUID | None = None,
    pickup_lat: float = 12.9716,
    pickup_lng: float = 77.5946,
) -> Order:
    return Order(
        id=uuid.uuid4(),
        customer_id=uuid.uuid4(),
        restaurant_id=uuid.uuid4(),
        rider_id=rider_id,
        status=status,
        payment_status=PaymentStatus.SUCCEEDED,
        total=Decimal("250.00"),
        items=[],
        delivery_lat=pickup_lat + 0.005,
        delivery_lng=pickup_lng + 0.005,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
    )


def _make_rider(
    *,
    rider_id: uuid.UUID | None = None,
    capacity: int = 2,
    active_order_count: int = 0,
    is_online: bool = True,
    last_seen_at: datetime | None = None,
    last_lat: float | None = 12.9716,
    last_lng: float | None = 77.5946,
) -> Rider:
    return Rider(
        id=rider_id or uuid.uuid4(),
        capacity=capacity,
        active_order_count=active_order_count,
        is_online=is_online,
        last_seen_at=last_seen_at,
        last_lat=last_lat,
        last_lng=last_lng,
    )


def _make_integrity_error(constraint_name: str, sqlstate: str = "23505") -> IntegrityError:
    cause = SimpleNamespace(sqlstate=sqlstate, constraint_name=constraint_name)
    orig = SimpleNamespace(__cause__=cause)
    return IntegrityError("INSERT INTO dispatch_offers ...", {}, orig)  # type: ignore[arg-type]


class TestGeoMathAndBoundingBox(unittest.TestCase):
    def test_haversine_clamping_and_antimeridian(self) -> None:
        self.assertEqual(haversine_km(12.9716, 77.5946, 12.9716, 77.5946), 0.0)
        # Antipodal points must not raise a math domain error.
        dist_anti = haversine_km(0.0, 0.0, 0.0, 180.0)
        self.assertGreater(dist_anti, 20000.0)
        # Across antimeridian: 179.99 -> -179.99 is ~2.22 km at the equator.
        dist_wrap = haversine_km(0.0, 179.99, 0.0, -179.99)
        self.assertAlmostEqual(dist_wrap, 2.2239, places=2)

    def test_bounding_box_wraparound_and_polar_handling(self) -> None:
        normal = _bounding_box_conditions(12.9716, 77.5946, 3.0)
        self.assertEqual(len(normal), 2)
        west_sql = str(
            _bounding_box_conditions(0.0, -179.99, 5.0)[1].compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
            )
        )
        self.assertIn("OR", west_sql)
        east_sql = str(
            _bounding_box_conditions(0.0, 179.99, 5.0)[1].compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
            )
        )
        self.assertIn("OR", east_sql)
        # At the pole, longitude filter is omitted completely.
        polar = _bounding_box_conditions(89.99, 10.0, 15.0)
        self.assertEqual(len(polar), 1)

    def test_coords_match_redis_tolerance_and_wraparound(self) -> None:
        self.assertTrue(_coords_match_redis(12.9716, 77.5946, 12.97161, 77.59461))
        self.assertFalse(_coords_match_redis(12.9716, 77.5946, 12.9730, 77.5946))
        self.assertTrue(_coords_match_redis(0.0, 179.99998, 0.0, -179.99998))


class TestDispatchQueue(unittest.IsolatedAsyncioTestCase):
    async def test_enqueue_serializes_only_order_id(self) -> None:
        client = AsyncMock()
        oid = uuid.uuid4()
        await enqueue_dispatch_job(client, oid)
        client.lpush.assert_awaited_once()
        key, payload = client.lpush.await_args.args
        self.assertEqual(key, DISPATCH_QUEUE_KEY)
        self.assertEqual(json.loads(payload), {"order_id": str(oid)})

    async def test_enqueue_wraps_redis_error(self) -> None:
        client = AsyncMock()
        client.lpush.side_effect = RedisConnectionError("redis://secret@host:6379")
        with self.assertRaises(RedisUnavailableError) as ctx:
            await enqueue_dispatch_job(client, uuid.uuid4())
        self.assertNotIn("secret", str(ctx.exception))

    async def test_pop_dispatch_job_variants(self) -> None:
        oid = uuid.uuid4()
        client = AsyncMock()

        client.brpop.return_value = (DISPATCH_QUEUE_KEY, json.dumps({"order_id": str(oid)}))
        self.assertEqual(await pop_dispatch_job(client, timeout_seconds=2), oid)

        client.brpop.return_value = (DISPATCH_QUEUE_KEY, str(oid))
        self.assertEqual(await pop_dispatch_job(client, timeout_seconds=1), oid)

        client.brpop.return_value = (DISPATCH_QUEUE_KEY, "not-json-or-uuid")
        self.assertIsNone(await pop_dispatch_job(client, timeout_seconds=1))

        client.brpop.return_value = None
        self.assertIsNone(await pop_dispatch_job(client, timeout_seconds=1))

        with self.assertRaises(ValueError):
            await pop_dispatch_job(client, timeout_seconds=0)

    async def test_schedule_and_promote_retries(self) -> None:
        oid = uuid.uuid4()
        client = AsyncMock()
        due_at = await schedule_dispatch_retry(client, oid, delay_seconds=5, now=100.0)
        self.assertEqual(due_at, 105.0)
        client.zadd.assert_awaited_once_with(
            DISPATCH_RETRY_ZSET_KEY,
            {json.dumps({"order_id": str(oid)}, separators=(",", ":")): 105.0},
            nx=False,
        )

        client.zadd.reset_mock()
        await schedule_dispatch_retry(
            client, oid, delay_seconds=0, now=102.0, only_if_absent=True
        )
        client.zadd.assert_awaited_once_with(
            DISPATCH_RETRY_ZSET_KEY,
            {json.dumps({"order_id": str(oid)}, separators=(",", ":")): 102.0},
            nx=True,
        )

        with self.assertRaises(ValueError):
            await schedule_dispatch_retry(client, oid, delay_seconds=-1)

        client.eval.return_value = 2
        promoted = await promote_due_retries(client, now=110.0, limit=50)
        self.assertEqual(promoted, 2)
        client.eval.assert_awaited_once()

        with self.assertRaises(ValueError):
            await promote_due_retries(client, limit=0)


class TestOutboxPublisher(unittest.IsolatedAsyncioTestCase):
    async def test_empty_batch_rolls_back_and_returns_zero(self) -> None:
        session = AsyncMock()
        session.execute.return_value = _scalars_result([])
        redis_client = AsyncMock()

        count = await publish_outbox_batch(session, redis_client, batch_size=10)
        self.assertEqual(count, 0)
        session.rollback.assert_awaited_once()
        session.commit.assert_not_awaited()
        redis_client.lpush.assert_not_awaited()

    async def test_uses_for_update_skip_locked(self) -> None:
        session = AsyncMock()
        session.execute.return_value = _scalars_result([])
        await publish_outbox_batch(session, AsyncMock(), batch_size=25)
        stmt = session.execute.await_args.args[0]
        compiled = str(stmt.compile(dialect=postgresql.dialect()))
        self.assertIn("FOR UPDATE SKIP LOCKED", compiled)
        self.assertIn("published IS false", compiled)

    async def test_publishes_rows_and_commits_once(self) -> None:
        row1 = DispatchOutbox(id=1, order_id=uuid.uuid4(), published=False)
        row2 = DispatchOutbox(id=2, order_id=uuid.uuid4(), published=False)
        session = AsyncMock()
        session.execute.return_value = _scalars_result([row1, row2])
        redis_client = AsyncMock()

        count = await publish_outbox_batch(session, redis_client, batch_size=10)
        self.assertEqual(count, 2)
        self.assertTrue(row1.published)
        self.assertTrue(row2.published)
        self.assertIsNotNone(row1.published_at)
        self.assertIsNotNone(row2.published_at)
        self.assertEqual(redis_client.lpush.await_count, 2)
        session.commit.assert_awaited_once()

    async def test_redis_failure_on_first_row_rolls_back_and_raises(self) -> None:
        row = DispatchOutbox(id=1, order_id=uuid.uuid4(), published=False)
        session = AsyncMock()
        session.execute.return_value = _scalars_result([row])
        redis_client = AsyncMock()
        redis_client.lpush.side_effect = RedisConnectionError("down")

        with self.assertRaises(RedisUnavailableError):
            await publish_outbox_batch(session, redis_client)

        self.assertFalse(row.published)
        self.assertIsNone(row.published_at)
        session.commit.assert_not_awaited()
        self.assertGreaterEqual(session.rollback.await_count, 1)

    async def test_redis_failure_on_second_row_commits_first_and_leaves_second(self) -> None:
        row1 = DispatchOutbox(id=1, order_id=uuid.uuid4(), published=False)
        row2 = DispatchOutbox(id=2, order_id=uuid.uuid4(), published=False)
        session = AsyncMock()
        session.execute.return_value = _scalars_result([row1, row2])
        redis_client = AsyncMock()
        redis_client.lpush.side_effect = [1, RedisConnectionError("down")]

        count = await publish_outbox_batch(session, redis_client)
        self.assertEqual(count, 1)
        self.assertTrue(row1.published)
        self.assertFalse(row2.published)
        self.assertIsNone(row2.published_at)
        session.commit.assert_awaited_once()
        session.rollback.assert_not_awaited()

    async def test_commit_failure_after_publish_always_rolls_back(self) -> None:
        row = DispatchOutbox(id=1, order_id=uuid.uuid4(), published=False)
        session = AsyncMock()
        session.execute.return_value = _scalars_result([row])
        session.commit.side_effect = RuntimeError("db commit dropped")
        redis_client = AsyncMock()

        with self.assertRaises(RuntimeError):
            await publish_outbox_batch(session, redis_client)

        session.rollback.assert_awaited_once()

    async def test_rejects_non_positive_batch_size(self) -> None:
        with self.assertRaises(ValueError):
            await publish_outbox_batch(AsyncMock(), AsyncMock(), batch_size=0)


class TestDispatchService(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)
        self.settings = Settings(
            _env_file=None,
            dispatch_offer_timeout_seconds=30,
            rider_offline_threshold_seconds=60,
        )

    def test_retry_delay_is_bounded(self) -> None:
        self.assertEqual(_compute_retry_delay_seconds(0), DISPATCH_RETRY_BASE_SECONDS)
        self.assertEqual(_compute_retry_delay_seconds(1), 10)
        self.assertEqual(_compute_retry_delay_seconds(2), DISPATCH_RETRY_MAX_SECONDS)
        self.assertEqual(_compute_retry_delay_seconds(20), DISPATCH_RETRY_MAX_SECONDS)

    def test_integrity_error_narrowing(self) -> None:
        self.assertTrue(
            _is_offer_uniqueness_conflict(
                _make_integrity_error("uq_offers_one_pending_per_order")
            )
        )
        self.assertTrue(
            _is_offer_uniqueness_conflict(
                _make_integrity_error("uq_offers_one_accepted_per_order")
            )
        )
        self.assertFalse(
            _is_offer_uniqueness_conflict(_make_integrity_error("some_other_unique_constraint"))
        )
        self.assertFalse(
            _is_offer_uniqueness_conflict(
                _make_integrity_error("uq_offers_one_pending_per_order", sqlstate="23503")
            )
        )

    async def test_ignores_non_ready_or_assigned_orders(self) -> None:
        for order in (
            None,
            _make_order(status=OrderStatus.PLACED),
            _make_order(status=OrderStatus.ACCEPTED),
            _make_order(status=OrderStatus.CANCELLED),
            _make_order(status=OrderStatus.DELIVERED),
            _make_order(status=OrderStatus.READY, rider_id=uuid.uuid4()),
        ):
            session = AsyncMock()
            session.execute.return_value = _scalar_result(order)
            offer = await dispatch_order(
                session, AsyncMock(), uuid.uuid4(), now=self.now, settings=self.settings
            )
            self.assertIsNone(offer)
            session.rollback.assert_awaited_once()

    async def test_existing_pending_or_accepted_offer_is_noop(self) -> None:
        order = _make_order()
        for existing_status in (DispatchOfferStatus.PENDING, DispatchOfferStatus.ACCEPTED):
            prior = DispatchOffer(
                id=uuid.uuid4(),
                order_id=order.id,
                rider_id=uuid.uuid4(),
                status=existing_status,
                distance_km=1.0,
                attempt_number=1,
                created_at=self.now,
                expires_at=self.now + timedelta(seconds=30),
            )
            session = AsyncMock()
            session.execute.side_effect = [_scalar_result(order), _scalars_result([prior])]
            offer = await dispatch_order(
                session, AsyncMock(), order.id, now=self.now, settings=self.settings
            )
            self.assertIsNone(offer)
            session.rollback.assert_awaited_once()

    async def test_redis_fast_path_fallback_on_error_timeout_and_disagreement(self) -> None:
        # 1. Redis error -> returns None safely.
        with patch(
            "app.modules.dispatch.service.find_nearby_riders",
            new=AsyncMock(side_effect=RedisUnavailableError()),
        ):
            res = await _probe_redis_fast_path(
                AsyncMock(),
                AsyncMock(),
                12.9716,
                77.5946,
                3.0,
                excluded_rider_ids=set(),
                now=self.now,
                offline_threshold_seconds=60,
            )
        self.assertIsNone(res)

        # 2. Redis timeout -> returns None safely.
        with patch(
            "app.modules.dispatch.service.find_nearby_riders",
            new=AsyncMock(side_effect=TimeoutError()),
        ):
            res = await _probe_redis_fast_path(
                AsyncMock(),
                AsyncMock(),
                12.9716,
                77.5946,
                3.0,
                excluded_rider_ids=set(),
                now=self.now,
                offline_threshold_seconds=60,
            )
        self.assertIsNone(res)

        # 3. Coordinate disagreement -> returns None so PG authoritative query runs.
        rider = _make_rider(last_lat=12.9900, last_lng=77.5946, last_seen_at=self.now)
        nearby = [NearbyRider(rider_id=str(rider.id), lat=12.9716, lng=77.5946, distance_km=0.0)]
        session = AsyncMock()
        session.execute.return_value = _scalars_result([rider])
        with patch("app.modules.dispatch.service.find_nearby_riders", return_value=nearby):
            res = await _probe_redis_fast_path(
                session,
                AsyncMock(),
                12.9716,
                77.5946,
                3.0,
                excluded_rider_ids=set(),
                now=self.now,
                offline_threshold_seconds=60,
            )
        self.assertIsNone(res)

    async def test_rider_becoming_ineligible_retries_within_same_radius(self) -> None:
        order = _make_order()
        r_race_lost = _make_rider(
            capacity=2,
            active_order_count=2,
            last_seen_at=self.now,
            last_lat=12.972,
            last_lng=77.5946,
        )
        r_winner = _make_rider(
            capacity=2,
            active_order_count=1,
            last_seen_at=self.now,
            last_lat=12.973,
            last_lng=77.5946,
        )
        session = AsyncMock()
        session.add = MagicMock()
        # First lock returns full rider; second lock returns eligible rider.
        session.execute.side_effect = [
            _scalar_result(r_race_lost),
            _scalar_result(r_winner),
        ]
        seen_calls: list[tuple[float, set[uuid.UUID], bool]] = []

        async def _fake_find(
            _s: object,
            _r: object,
            _lat: float,
            _lng: float,
            radius_km: float,
            *,
            excluded_rider_ids: set[uuid.UUID],
            now: datetime,
            offline_threshold_seconds: int,
            use_redis_fast_path: bool,
        ) -> tuple[uuid.UUID, float] | None:
            seen_calls.append((radius_km, set(excluded_rider_ids), use_redis_fast_path))
            if radius_km == 3.0 and r_race_lost.id not in excluded_rider_ids:
                return r_race_lost.id, 0.05
            if radius_km == 3.0 and r_winner.id not in excluded_rider_ids:
                return r_winner.id, 0.15
            return None

        added: list[object] = []
        session.add = MagicMock(side_effect=added.append)
        with patch(
            "app.modules.dispatch.service._find_candidate_in_radius", side_effect=_fake_find
        ):
            offer = await _try_lock_and_create_offer(
                session,
                AsyncMock(),
                order,
                [],
                base_excluded_ids=set(),
                race_excluded_ids=set(),
                now=self.now,
                offline_threshold_seconds=60,
                offer_timeout_seconds=30,
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, r_winner.id)
        self.assertEqual(offer.attempt_number, 1)
        self.assertEqual(offer.expires_at - offer.created_at, timedelta(seconds=30))
        self.assertIsNone(order.rider_id)
        self.assertEqual(r_winner.active_order_count, 1)
        self.assertTrue(any(isinstance(obj, OrderEvent) for obj in added))
        # Stayed in 3.0 km radius; second attempt bypassed Redis fast path.
        self.assertEqual(seen_calls[0], (3.0, set(), True))
        self.assertEqual(seen_calls[1], (3.0, {r_race_lost.id}, False))

    async def test_no_eligible_rider_schedules_bounded_retry(self) -> None:
        order = _make_order()
        session = AsyncMock()
        session.execute.side_effect = [
            _scalar_result(order),
            _scalars_result([]),
        ]
        redis_client = AsyncMock()
        with (
            patch(
                "app.modules.dispatch.service._find_candidate_in_radius",
                new=AsyncMock(return_value=None),
            ),
            patch("app.modules.dispatch.service.schedule_dispatch_retry") as mock_retry,
        ):
            offer = await dispatch_order(
                session, redis_client, order.id, now=self.now, settings=self.settings
            )

        self.assertIsNone(offer)
        session.rollback.assert_awaited_once()
        mock_retry.assert_awaited_once_with(
            redis_client,
            order.id,
            delay_seconds=DISPATCH_RETRY_BASE_SECONDS,
            now=self.now.timestamp(),
        )

    async def test_cooldown_allows_reoffering_previously_attempted_rider(self) -> None:
        order = _make_order()
        rider = _make_rider(last_seen_at=self.now)
        old_time = self.now - timedelta(seconds=DISPATCH_CYCLE_COOLDOWN_SECONDS + 5)
        prior = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            status=DispatchOfferStatus.EXPIRED,
            distance_km=0.5,
            attempt_number=1,
            created_at=old_time - timedelta(seconds=30),
            expires_at=old_time,
            responded_at=old_time,
        )
        session = AsyncMock()
        session.add = MagicMock()
        session.execute.side_effect = [
            _scalar_result(order),
            _scalars_result([prior]),
            _scalar_result(rider),  # locked_rider during cooldown sweep
        ]

        async def _fake_find(
            _s: object,
            _r: object,
            _lat: float,
            _lng: float,
            radius_km: float,
            *,
            excluded_rider_ids: set[uuid.UUID],
            now: datetime,
            offline_threshold_seconds: int,
            use_redis_fast_path: bool,
        ) -> tuple[uuid.UUID, float] | None:
            if rider.id in excluded_rider_ids:
                return None
            return (rider.id, 0.0) if radius_km == 3.0 else None

        with patch(
            "app.modules.dispatch.service._find_candidate_in_radius", side_effect=_fake_find
        ):
            offer = await dispatch_order(
                session, AsyncMock(), order.id, now=self.now, settings=self.settings
            )

        assert offer is not None
        self.assertEqual(offer.rider_id, rider.id)
        self.assertEqual(offer.attempt_number, 2)

    async def test_unique_constraint_conflict_returns_none_unrelated_raises(self) -> None:
        order = _make_order()
        rider = _make_rider(last_seen_at=self.now)

        session1 = AsyncMock()
        session1.add = MagicMock()
        session1.execute.side_effect = [
            _scalar_result(order),
            _scalars_result([]),
            _scalar_result(rider),
        ]
        session1.commit.side_effect = _make_integrity_error("uq_offers_one_pending_per_order")
        with patch(
            "app.modules.dispatch.service._find_candidate_in_radius",
            new=AsyncMock(return_value=(rider.id, 0.0)),
        ):
            res = await dispatch_order(
                session1, AsyncMock(), order.id, now=self.now, settings=self.settings
            )
        self.assertIsNone(res)
        session1.rollback.assert_awaited_once()

        session2 = AsyncMock()
        session2.add = MagicMock()
        session2.execute.side_effect = [
            _scalar_result(order),
            _scalars_result([]),
            _scalar_result(rider),
        ]
        session2.commit.side_effect = _make_integrity_error("unrelated_constraint")
        with (
            patch(
                "app.modules.dispatch.service._find_candidate_in_radius",
                new=AsyncMock(return_value=(rider.id, 0.0)),
            ),
            self.assertRaises(IntegrityError),
        ):
            await dispatch_order(
                session2, AsyncMock(), order.id, now=self.now, settings=self.settings
            )
        session2.rollback.assert_awaited_once()

    async def test_expire_overdue_offers_transitions_and_enqueues_retry(self) -> None:
        order = _make_order(status=OrderStatus.READY, rider_id=None)
        offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=order.id,
            rider_id=uuid.uuid4(),
            status=DispatchOfferStatus.PENDING,
            distance_km=1.0,
            attempt_number=1,
            created_at=self.now - timedelta(seconds=35),
            expires_at=self.now - timedelta(seconds=5),
            responded_at=None,
        )
        session = AsyncMock()
        session.add = MagicMock()
        session.execute.side_effect = [
            _rows_result([(offer.id, order.id)]),
            _scalar_result(order),
            _scalar_result(offer),
        ]
        redis_client = AsyncMock()
        with patch("app.modules.dispatch.service.enqueue_dispatch_job") as mock_enqueue:
            expired = await expire_overdue_offers(session, redis_client, now=self.now)

        self.assertEqual(expired, 1)
        self.assertEqual(offer.status, DispatchOfferStatus.EXPIRED)
        self.assertEqual(offer.responded_at, self.now)
        session.commit.assert_awaited_once()
        mock_enqueue.assert_awaited_once_with(redis_client, order.id)

    async def test_reconcile_uses_only_if_absent_to_preserve_backoff(self) -> None:
        oid_recent = uuid.uuid4()
        oid_stale = uuid.uuid4()
        session = AsyncMock()
        session.execute.side_effect = [
            _scalars_result([oid_recent, oid_stale]),
            _scalar_result(self.now - timedelta(seconds=2)),
            _scalar_result(self.now - timedelta(seconds=20)),
        ]
        redis_client = AsyncMock()
        with patch("app.modules.dispatch.service.schedule_dispatch_retry") as mock_schedule:
            reconciled = await reconcile_ready_orders(
                session, redis_client, now=self.now, min_retry_gap_seconds=5
            )

        self.assertEqual(reconciled, 1)
        session.rollback.assert_awaited_once()
        mock_schedule.assert_awaited_once_with(
            redis_client,
            oid_stale,
            delay_seconds=0,
            now=self.now.timestamp(),
            only_if_absent=True,
        )


class TestDispatchWorker(unittest.IsolatedAsyncioTestCase):
    async def test_worker_disposes_engine_even_if_redis_close_fails(self) -> None:
        worker = DispatchWorker(poll_interval_seconds=0.1)
        worker.request_stop()
        fake_engine = SimpleNamespace(dispose=AsyncMock())

        with (
            patch(
                "app.modules.dispatch.worker.close_redis_client",
                new=AsyncMock(side_effect=RuntimeError("redis close error")),
            ) as mock_close_redis,
            patch("app.modules.dispatch.worker.engine", fake_engine),
        ):
            await worker.run()

        mock_close_redis.assert_awaited_once()
        fake_engine.dispose.assert_awaited_once()

    async def test_worker_run_once_executes_all_stages(self) -> None:
        oid = uuid.uuid4()
        dummy_session = AsyncMock()
        ctx = AsyncMock()
        ctx.__aenter__.return_value = dummy_session
        ctx.__aexit__.return_value = None
        factory = MagicMock(return_value=ctx)
        worker = DispatchWorker(session_factory=factory, poll_interval_seconds=0.5)

        with (
            patch("app.modules.dispatch.worker.get_redis_client", return_value=AsyncMock()),
            patch("app.modules.dispatch.worker.publish_outbox_batch", new=AsyncMock()) as m_pub,
            patch("app.modules.dispatch.worker.expire_overdue_offers", new=AsyncMock()) as m_exp,
            patch("app.modules.dispatch.worker.promote_due_retries", new=AsyncMock()) as m_prom,
            patch("app.modules.dispatch.worker.reconcile_ready_orders", new=AsyncMock()) as m_rec,
            patch("app.modules.dispatch.worker.pop_dispatch_job", new=AsyncMock(return_value=oid)),
            patch("app.modules.dispatch.worker.dispatch_order", new=AsyncMock()) as m_disp,
        ):
            await worker.run_once(include_reconcile=True)

        m_pub.assert_awaited_once()
        m_exp.assert_awaited_once()
        m_prom.assert_awaited_once()
        m_rec.assert_awaited_once()
        m_disp.assert_awaited_once()
