"""Unit tests for M7 SSE live order tracking, publishing, recovery, and cleanup."""

from __future__ import annotations

import asyncio
import json
import unittest
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from redis.exceptions import ConnectionError as RedisConnectionError

from app.config import Settings
from app.core.exceptions import ForbiddenError, NotFoundError
from app.core.security import AuthenticatedUser, UserRole, create_access_token
from app.db.models import Order, OrderStatus, PaymentStatus
from app.db.session import get_db_session
from app.main import create_app
from app.modules.orders.tracking import (
    _parse_notification_type,
    build_tracking_snapshot,
    format_sse_event,
    publish_active_orders_location,
    publish_tracking_event,
    stream_order_tracking,
    tracking_channel,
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


def _make_order(
    *,
    customer_id: uuid.UUID | None = None,
    restaurant_id: uuid.UUID | None = None,
    rider_id: uuid.UUID | None = None,
    status: OrderStatus = OrderStatus.READY,
    eta_seconds: int | None = None,
    delay_reason: str | None = None,
) -> Order:
    now = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
    return Order(
        id=uuid.uuid4(),
        customer_id=customer_id or uuid.uuid4(),
        restaurant_id=restaurant_id or uuid.uuid4(),
        rider_id=rider_id,
        status=status,
        payment_status=PaymentStatus.SUCCEEDED,
        total=Decimal("150.00"),
        items=[],
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9800,
        delivery_lng=77.6000,
        eta_seconds=eta_seconds,
        delay_reason=delay_reason,
        created_at=now,
        updated_at=now,
    )


def _parse_sse(raw: str) -> tuple[str | None, str, dict]:
    event_id: str | None = None
    event_name = ""
    data: dict = {}
    for line in raw.strip().split("\n"):
        if line.startswith("id: "):
            event_id = line[4:]
        elif line.startswith("event: "):
            event_name = line[7:]
        elif line.startswith("data: "):
            data = json.loads(line[6:])
    return event_id, event_name, data


class _FakeRequest:
    def __init__(self, disconnect_after: int = 999) -> None:
        self._checks = 0
        self._disconnect_after = disconnect_after

    async def is_disconnected(self) -> bool:
        self._checks += 1
        return self._checks >= self._disconnect_after


class TestTrackingFormattingAndPublishers(unittest.IsolatedAsyncioTestCase):
    def test_format_sse_event_spec_compliance(self) -> None:
        raw = format_sse_event("snapshot", {"status": "READY"}, event_id="42")
        self.assertTrue(raw.endswith("\n\n"))
        ev_id, name, payload = _parse_sse(raw)
        self.assertEqual(ev_id, "42")
        self.assertEqual(name, "snapshot")
        self.assertEqual(payload, {"status": "READY"})

    def test_parse_notification_type_rejects_malformed(self) -> None:
        self.assertEqual(
            _parse_notification_type(json.dumps({"event_type": "order.updated"})),
            "order.updated",
        )
        self.assertEqual(
            _parse_notification_type(json.dumps({"event_type": "rider.location"})),
            "rider.location",
        )
        self.assertIsNone(_parse_notification_type("not-json"))
        self.assertIsNone(_parse_notification_type("[]"))
        self.assertIsNone(_parse_notification_type(json.dumps({"event_type": "unknown"})))

    async def test_publish_tracking_event_is_best_effort(self) -> None:
        oid = uuid.uuid4()
        self.assertFalse(await publish_tracking_event(None, oid, "order.updated"))

        client = AsyncMock()
        self.assertTrue(await publish_tracking_event(client, oid, "order.updated"))
        client.publish.assert_awaited_once()
        self.assertEqual(client.publish.await_args.args[0], tracking_channel(oid))

        client.publish.side_effect = RedisConnectionError("down")
        self.assertFalse(await publish_tracking_event(client, oid, "order.updated"))

        # RuntimeError (e.g. closed/mismatched loop) must also never fail a committed mutation.
        client.publish.side_effect = RuntimeError("attached to a different loop")
        self.assertFalse(await publish_tracking_event(client, oid, "order.updated"))

        with self.assertRaises(ValueError):
            await publish_tracking_event(client, oid, "invalid.type")

    async def test_publish_active_orders_location_handles_multiple_orders(self) -> None:
        rid = uuid.uuid4()
        o1, o2 = uuid.uuid4(), uuid.uuid4()
        session = AsyncMock()
        session.execute.return_value = _scalars_result([o1, o2])
        client = AsyncMock()

        count = await publish_active_orders_location(session, client, rid)
        self.assertEqual(count, 2)
        self.assertEqual(client.publish.await_count, 2)
        session.rollback.assert_awaited_once()


class TestTrackingSnapshotAndAuth(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_unassigned_has_no_invented_values_or_customer_pii(self) -> None:
        cust_id = uuid.uuid4()
        order = _make_order(customer_id=cust_id, rider_id=None, status=OrderStatus.READY)
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        session = AsyncMock()
        session.execute.side_effect = [_scalar_result(order), _scalar_result(7)]

        snap = await build_tracking_snapshot(session, order.id, actor=actor, actor_id=cust_id)
        self.assertEqual(snap["order_id"], str(order.id))
        self.assertEqual(snap["status"], "READY")
        self.assertIsNone(snap["rider"])
        self.assertIsNone(snap["eta_seconds"])
        self.assertIsNone(snap["delay_reason"])
        self.assertEqual(snap["last_event_id"], 7)
        self.assertNotIn("customer_id", snap)
        self.assertNotIn(str(cust_id), str(snap))

    async def test_snapshot_assigned_includes_only_assigned_rider_location(self) -> None:
        cust_id, rider_id = uuid.uuid4(), uuid.uuid4()
        seen = datetime(2026, 12, 26, 12, 1, 0, tzinfo=UTC)
        order = _make_order(
            customer_id=cust_id,
            rider_id=rider_id,
            status=OrderStatus.PICKED_UP,
            eta_seconds=420,
            delay_reason="ON_TIME",
        )
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        session = AsyncMock()
        session.execute.side_effect = [
            _scalar_result(order),
            _first_result((rider_id, True, 12.975, 77.596, seen)),
            _scalar_result(12),
        ]

        snap = await build_tracking_snapshot(session, order.id, actor=actor, actor_id=cust_id)
        self.assertEqual(snap["rider"]["id"], str(rider_id))
        self.assertEqual(snap["rider"]["location"], {"lat": 12.975, "lng": 77.596})
        self.assertEqual(snap["eta_seconds"], 420)
        self.assertEqual(snap["delay_reason"], "ON_TIME")

    async def test_snapshot_authorization_matrix(self) -> None:
        cust_id, rest_id, rider_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        order = _make_order(customer_id=cust_id, restaurant_id=rest_id, rider_id=rider_id)

        allowed = [
            (AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER), cust_id),
            (AuthenticatedUser(user_id=str(rest_id), role=UserRole.RESTAURANT), rest_id),
            (AuthenticatedUser(user_id=str(rider_id), role=UserRole.RIDER), rider_id),
            (AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.ADMIN), uuid.uuid4()),
        ]
        for actor, aid in allowed:
            session = AsyncMock()
            session.execute.side_effect = [
                _scalar_result(order),
                _first_result((rider_id, True, None, None, None)),
                _scalar_result(None),
            ]
            snap = await build_tracking_snapshot(session, order.id, actor=actor, actor_id=aid)
            self.assertIsNone(snap["rider"]["location"])

        denied = [
            (AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.CUSTOMER), uuid.uuid4()),
            (AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.RESTAURANT), uuid.uuid4()),
            (AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.RIDER), uuid.uuid4()),
        ]
        for actor, aid in denied:
            session = AsyncMock()
            session.execute.return_value = _scalar_result(order)
            with self.assertRaises(ForbiddenError):
                await build_tracking_snapshot(session, order.id, actor=actor, actor_id=aid)

        # Missing order -> 404.
        session_missing = AsyncMock()
        session_missing.execute.return_value = _scalar_result(None)
        with self.assertRaises(NotFoundError):
            await build_tracking_snapshot(
                session_missing,
                uuid.uuid4(),
                actor=AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER),
                actor_id=cust_id,
            )


class TestTrackingStreamLifecycle(unittest.IsolatedAsyncioTestCase):
    async def test_terminal_order_emits_snapshot_and_cleans_up_pubsub(self) -> None:
        cust_id = uuid.uuid4()
        order = _make_order(customer_id=cust_id, status=OrderStatus.DELIVERED)
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        pubsub = AsyncMock()
        redis_client = MagicMock()
        redis_client.pubsub.return_value = pubsub

        @asynccontextmanager
        async def _factory() -> AsyncGenerator[AsyncMock, None]:
            s = AsyncMock()
            s.execute.side_effect = [_scalar_result(order), _scalar_result(5)]
            yield s

        events: list[str] = []
        async for raw in stream_order_tracking(
            order_id=order.id,
            actor=actor,
            actor_id=cust_id,
            session_factory=_factory,  # type: ignore[arg-type]
            redis_client_provider=lambda: redis_client,
            request=_FakeRequest(),  # type: ignore[arg-type]
            heartbeat_seconds=10.0,
            reconcile_seconds=10.0,
        ):
            events.append(raw)

        self.assertEqual(len(events), 1)
        ev_id, name, data = _parse_sse(events[0])
        self.assertEqual(ev_id, "5")
        self.assertEqual(name, "snapshot")
        self.assertEqual(data["status"], "DELIVERED")
        pubsub.subscribe.assert_awaited_once_with(tracking_channel(order.id))
        pubsub.unsubscribe.assert_awaited_once_with(tracking_channel(order.id))
        pubsub.aclose.assert_awaited_once()

    async def test_notification_duplicate_dedupe_heartbeat_and_cleanup(self) -> None:
        cust_id = uuid.uuid4()
        o_ready = _make_order(customer_id=cust_id, status=OrderStatus.READY)
        o_picked = _make_order(customer_id=cust_id, status=OrderStatus.PICKED_UP)
        o_picked.id = o_ready.id
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)

        pubsub = AsyncMock()
        # 1st msg: duplicate same state (suppressed), 2nd msg: malformed (ignored),
        # 3rd msg: real update -> emits order.updated, then heartbeat fires.
        pubsub.get_message.side_effect = [
            {"type": "message", "data": json.dumps({"event_type": "order.updated"})},
            {"type": "message", "data": "bad-json"},
            {"type": "message", "data": json.dumps({"event_type": "order.updated"})},
            None,
        ]
        redis_client = MagicMock()
        redis_client.pubsub.return_value = pubsub

        snapshots = [
            (o_ready, 1),
            (o_ready, 1),  # unchanged -> deduplicated
            (o_picked, 2),  # changed -> emitted
        ]
        idx = 0

        @asynccontextmanager
        async def _factory() -> AsyncGenerator[AsyncMock, None]:
            nonlocal idx
            o, eid = snapshots[min(idx, len(snapshots) - 1)]
            idx += 1
            s = AsyncMock()
            s.execute.side_effect = [_scalar_result(o), _scalar_result(eid)]
            yield s

        events: list[tuple[str | None, str, dict]] = []
        gen = stream_order_tracking(
            order_id=o_ready.id,
            actor=actor,
            actor_id=cust_id,
            session_factory=_factory,  # type: ignore[arg-type]
            redis_client_provider=lambda: redis_client,
            request=_FakeRequest(disconnect_after=6),  # type: ignore[arg-type]
            heartbeat_seconds=0.05,
            reconcile_seconds=5.0,
        )
        async for raw in gen:
            events.append(_parse_sse(raw))
            if len(events) == 2:
                await asyncio.sleep(0.06)

        names = [e[1] for e in events]
        self.assertEqual(names[0], "snapshot")
        self.assertIn("order.updated", names)
        self.assertIn("heartbeat", names)
        pubsub.unsubscribe.assert_awaited_once()
        pubsub.aclose.assert_awaited_once()

    async def test_redis_error_during_stream_closes_pubsub_and_continues(self) -> None:
        cust_id = uuid.uuid4()
        order = _make_order(customer_id=cust_id, status=OrderStatus.READY)
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        pubsub = AsyncMock()
        pubsub.get_message.side_effect = RedisConnectionError("lost")
        redis_client = MagicMock()
        redis_client.pubsub.return_value = pubsub

        @asynccontextmanager
        async def _factory() -> AsyncGenerator[AsyncMock, None]:
            s = AsyncMock()
            s.execute.side_effect = [_scalar_result(order), _scalar_result(1)]
            yield s

        events: list[tuple[str | None, str, dict]] = []
        async for raw in stream_order_tracking(
            order_id=order.id,
            actor=actor,
            actor_id=cust_id,
            session_factory=_factory,  # type: ignore[arg-type]
            redis_client_provider=lambda: redis_client,
            request=_FakeRequest(disconnect_after=3),  # type: ignore[arg-type]
            heartbeat_seconds=0.05,
            reconcile_seconds=0.05,
            resubscribe_backoff_seconds=5.0,
        ):
            events.append(_parse_sse(raw))

        self.assertEqual(events[0][1], "snapshot")
        pubsub.aclose.assert_awaited_once()

    async def test_http_rejects_unauthenticated_before_streaming(self) -> None:
        settings = Settings(_env_file=None, jwt_secret="unit-test-tracking-jwt-secret-key")
        app = create_app()

        async def _override_db():
            s = AsyncMock()
            s.execute.return_value = _scalar_result(None)
            yield s

        app.dependency_overrides[get_db_session] = _override_db
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            with patch("app.core.security.get_settings", return_value=settings):
                r_no_auth = await client.get(f"/api/orders/{uuid.uuid4()}/track")
                bad_tok = create_access_token(
                    str(uuid.uuid4()), UserRole.CUSTOMER, settings=settings
                )
                r_bad_actor = await client.get(
                    f"/api/orders/{uuid.uuid4()}/track",
                    headers={"Authorization": f"Bearer {bad_tok}"},
                )

        self.assertEqual(r_no_auth.status_code, 401)
        self.assertEqual(r_bad_actor.status_code, 401)
