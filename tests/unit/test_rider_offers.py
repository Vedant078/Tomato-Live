"""Unit tests for M6 rider offer retrieval and atomic acceptance."""

from __future__ import annotations

import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from sqlalchemy.exc import IntegrityError

from app.config import Settings
from app.core.exceptions import ConflictError, ForbiddenError, NotFoundError, UnauthorizedError
from app.core.security import AuthenticatedUser, UserRole, create_access_token
from app.db.models import (
    DispatchOffer,
    DispatchOfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Rider,
)
from app.db.session import get_db_session
from app.main import create_app
from app.modules.riders.service import accept_rider_offer, list_rider_offers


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


def _rows_result(rows: list[tuple[object, ...]]) -> MagicMock:
    result = MagicMock()
    result.all.return_value = rows
    return result


def _first_result(row: tuple[object, ...] | None) -> MagicMock:
    result = MagicMock()
    result.first.return_value = row
    return result


def _make_integrity_error(constraint_name: str, sqlstate: str) -> IntegrityError:
    cause = SimpleNamespace(sqlstate=sqlstate, constraint_name=constraint_name)
    orig = SimpleNamespace(__cause__=cause)
    return IntegrityError("UPDATE ...", {}, orig)  # type: ignore[arg-type]


def _make_order(
    *,
    status: OrderStatus = OrderStatus.READY,
    rider_id: uuid.UUID | None = None,
) -> Order:
    return Order(
        id=uuid.uuid4(),
        customer_id=uuid.uuid4(),
        restaurant_id=uuid.uuid4(),
        rider_id=rider_id,
        status=status,
        payment_status=PaymentStatus.SUCCEEDED,
        total=Decimal("320.50"),
        items=[{"name": "Dosa", "unit_price": "320.50", "quantity": 1, "line_total": "320.50"}],
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9800,
        delivery_lng=77.6000,
        created_at=datetime(2026, 12, 26, 10, 0, 0, tzinfo=UTC),
    )


def _make_rider(
    *,
    rider_id: uuid.UUID | None = None,
    capacity: int = 2,
    active_order_count: int = 0,
    is_online: bool = True,
    last_seen_at: datetime | None = None,
) -> Rider:
    return Rider(
        id=rider_id or uuid.uuid4(),
        capacity=capacity,
        active_order_count=active_order_count,
        is_online=is_online,
        last_seen_at=last_seen_at,
        last_lat=12.9716,
        last_lng=77.5946,
    )


def _make_offer(
    *,
    order_id: uuid.UUID,
    rider_id: uuid.UUID,
    now: datetime,
    status: DispatchOfferStatus = DispatchOfferStatus.PENDING,
    expires_delta: timedelta = timedelta(seconds=30),
    attempt_number: int = 1,
) -> DispatchOffer:
    return DispatchOffer(
        id=uuid.uuid4(),
        order_id=order_id,
        rider_id=rider_id,
        status=status,
        distance_km=1.25,
        attempt_number=attempt_number,
        created_at=now,
        expires_at=now + expires_delta,
        responded_at=None,
    )


class TestRiderOffersService(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 26, 10, 5, 0, tzinfo=UTC)
        self.rider_id = uuid.uuid4()
        self.actor = AuthenticatedUser(user_id=str(self.rider_id), role=UserRole.RIDER)
        self.admin_id = uuid.uuid4()
        self.admin = AuthenticatedUser(user_id=str(self.admin_id), role=UserRole.ADMIN)
        self.settings = Settings(
            _env_file=None,
            rider_offline_threshold_seconds=60,
            dispatch_offer_timeout_seconds=30,
        )

    # --- Offer retrieval ---

    async def test_list_rider_offers_returns_actionable_without_customer_pii(self) -> None:
        order = _make_order()
        offer = _make_offer(order_id=order.id, rider_id=self.rider_id, now=self.now)
        session = AsyncMock()
        session.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _scalar_result(self.now),
            _rows_result([(offer, order)]),
        ]

        res = await list_rider_offers(session, self.actor, self.rider_id)
        self.assertEqual(len(res.offers), 1)
        item = res.offers[0]
        self.assertEqual(item.offer_id, str(offer.id))
        self.assertEqual(item.order_id, str(order.id))
        self.assertEqual(item.order_total, "320.50")
        self.assertEqual(item.status, "PENDING")
        # Confirm no customer identifier leaked in serialized offer JSON.
        dumped = item.model_dump()
        self.assertNotIn("customer_id", dumped)
        self.assertNotIn(str(order.customer_id), str(dumped))
        session.commit.assert_not_awaited()

    async def test_list_rider_offers_rbac_and_missing_rider(self) -> None:
        other_rider = uuid.uuid4()
        with self.assertRaises(ForbiddenError):
            await list_rider_offers(AsyncMock(), self.actor, other_rider)

        customer = AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.CUSTOMER)
        with self.assertRaises(ForbiddenError):
            await list_rider_offers(AsyncMock(), customer, self.rider_id)

        # Admin allowed to query rider's offers.
        session_admin = AsyncMock()
        session_admin.execute.side_effect = [
            _scalar_result(UserRole.ADMIN),
            _scalar_result(self.rider_id),
            _scalar_result(self.now),
            _rows_result([]),
        ]
        res = await list_rider_offers(session_admin, self.admin, self.rider_id)
        self.assertEqual(res.offers, [])

        # Missing rider -> 404.
        session_missing = AsyncMock()
        session_missing.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(None),
        ]
        with self.assertRaises(NotFoundError):
            await list_rider_offers(session_missing, self.actor, self.rider_id)

        # Deleted actor -> 401.
        session_bad_actor = AsyncMock()
        session_bad_actor.execute.return_value = _scalar_result(None)
        with self.assertRaises(UnauthorizedError):
            await list_rider_offers(session_bad_actor, self.actor, self.rider_id)

    # --- Offer acceptance ---

    async def test_accept_offer_success_cancels_competing_and_increments_once(self) -> None:
        order = _make_order()
        rider = _make_rider(
            rider_id=self.rider_id, capacity=2, active_order_count=1, last_seen_at=self.now
        )
        offer = _make_offer(order_id=order.id, rider_id=self.rider_id, now=self.now)
        competing = _make_offer(order_id=order.id, rider_id=uuid.uuid4(), now=self.now)

        added: list[object] = []
        session = AsyncMock()
        session.add = MagicMock(side_effect=added.append)
        session.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result((order.id, self.rider_id)),
            _scalar_result(order),
            _scalar_result(rider),
            _scalar_result(offer),
            _scalar_result(self.now),
            _scalars_result([competing]),
        ]

        with patch("app.modules.riders.service.get_settings", return_value=self.settings):
            res = await accept_rider_offer(session, self.actor, self.rider_id, offer.id)

        self.assertEqual(res.offer_status, "ACCEPTED")
        self.assertEqual(res.order_status, "READY")
        self.assertEqual(res.active_order_count, 2)
        self.assertEqual(res.capacity, 2)
        self.assertFalse(res.idempotent_replay)
        self.assertEqual(order.rider_id, self.rider_id)
        self.assertEqual(offer.status, DispatchOfferStatus.ACCEPTED)
        self.assertEqual(offer.responded_at, self.now)
        self.assertEqual(competing.status, DispatchOfferStatus.CANCELLED)
        self.assertEqual(competing.responded_at, self.now)
        self.assertTrue(any(isinstance(obj, OrderEvent) for obj in added))
        session.commit.assert_awaited_once()

    async def test_accept_offer_idempotent_replay_does_not_increment_capacity(self) -> None:
        order = _make_order(rider_id=self.rider_id)
        rider = _make_rider(
            rider_id=self.rider_id, capacity=2, active_order_count=2, last_seen_at=self.now
        )
        offer = _make_offer(
            order_id=order.id,
            rider_id=self.rider_id,
            now=self.now - timedelta(seconds=60),
            status=DispatchOfferStatus.ACCEPTED,
        )
        offer.responded_at = self.now - timedelta(seconds=45)

        session = AsyncMock()
        session.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result((order.id, self.rider_id)),
            _scalar_result(order),
            _scalar_result(rider),
            _scalar_result(offer),
        ]

        with patch("app.modules.riders.service.get_settings", return_value=self.settings):
            res = await accept_rider_offer(session, self.actor, self.rider_id, offer.id)

        self.assertTrue(res.idempotent_replay)
        self.assertEqual(res.active_order_count, 2)
        self.assertEqual(rider.active_order_count, 2)
        session.rollback.assert_awaited_once()
        session.commit.assert_not_awaited()

    async def test_accept_offer_rejection_matrix(self) -> None:
        cases = [
            (
                "full_capacity",
                dict(capacity=2, active_order_count=2),
                {},
                {},
                "RIDER_CAPACITY_FULL",
            ),
            ("offline", dict(is_online=False), {}, {}, "RIDER_OFFLINE"),
            (
                "stale_location",
                dict(last_seen_at=self.now - timedelta(seconds=61)),
                {},
                {},
                "RIDER_LOCATION_STALE",
            ),
            (
                "expired_by_clock",
                {},
                {},
                dict(expires_delta=timedelta(seconds=-1)),
                "OFFER_EXPIRED",
            ),
            (
                "expired_status",
                {},
                {},
                dict(status=DispatchOfferStatus.EXPIRED),
                "OFFER_EXPIRED",
            ),
            (
                "cancelled_status",
                {},
                {},
                dict(status=DispatchOfferStatus.CANCELLED),
                "OFFER_NOT_PENDING",
            ),
            (
                "order_not_ready",
                {},
                dict(status=OrderStatus.CANCELLED),
                {},
                "ORDER_NOT_READY",
            ),
            (
                "order_already_assigned",
                {},
                dict(rider_id=uuid.uuid4()),
                {},
                "ORDER_ALREADY_ASSIGNED",
            ),
        ]

        for label, rider_kw, order_kw, offer_kw, expected_code in cases:
            with self.subTest(case=label):
                order = _make_order(**order_kw)
                rider_args = {"rider_id": self.rider_id, "last_seen_at": self.now, **rider_kw}
                rider = _make_rider(**rider_args)
                offer = _make_offer(
                    order_id=order.id, rider_id=self.rider_id, now=self.now, **offer_kw
                )
                session = AsyncMock()
                session.execute.side_effect = [
                    _scalar_result(UserRole.RIDER),
                    _scalar_result(self.rider_id),
                    _first_result((order.id, self.rider_id)),
                    _scalar_result(order),
                    _scalar_result(rider),
                    _scalar_result(offer),
                    _scalar_result(self.now),
                ]
                with (
                    patch("app.modules.riders.service.get_settings", return_value=self.settings),
                    self.assertRaises(ConflictError) as ctx,
                ):
                    await accept_rider_offer(session, self.actor, self.rider_id, offer.id)
                self.assertEqual(ctx.exception.error_code, expected_code)
                session.rollback.assert_awaited_once()
                session.commit.assert_not_awaited()

    async def test_accept_offer_wrong_owner_and_missing_offer(self) -> None:
        other_offer = uuid.uuid4()
        session_wrong = AsyncMock()
        session_wrong.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result((uuid.uuid4(), uuid.uuid4())),
        ]
        with self.assertRaises(ForbiddenError):
            await accept_rider_offer(session_wrong, self.actor, self.rider_id, other_offer)

        session_missing = AsyncMock()
        session_missing.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result(None),
        ]
        with self.assertRaises(NotFoundError):
            await accept_rider_offer(session_missing, self.actor, self.rider_id, other_offer)

    async def test_accept_offer_integrity_error_narrowing(self) -> None:
        order = _make_order()
        rider = _make_rider(rider_id=self.rider_id, last_seen_at=self.now)
        offer = _make_offer(order_id=order.id, rider_id=self.rider_id, now=self.now)

        # Known accepted-offer uniqueness violation -> 409 ORDER_ALREADY_ASSIGNED.
        session1 = AsyncMock()
        session1.add = MagicMock()
        session1.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result((order.id, self.rider_id)),
            _scalar_result(order),
            _scalar_result(rider),
            _scalar_result(offer),
            _scalar_result(self.now),
            _scalars_result([]),
        ]
        session1.commit.side_effect = _make_integrity_error(
            "uq_offers_one_accepted_per_order", "23505"
        )
        with (
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
            self.assertRaises(ConflictError) as ctx,
        ):
            await accept_rider_offer(session1, self.actor, self.rider_id, offer.id)
        self.assertEqual(ctx.exception.error_code, "ORDER_ALREADY_ASSIGNED")
        session1.rollback.assert_awaited_once()

        # Unrelated IntegrityError must propagate (use fresh model instances).
        order2 = _make_order()
        rider2 = _make_rider(rider_id=self.rider_id, last_seen_at=self.now)
        offer2 = _make_offer(order_id=order2.id, rider_id=self.rider_id, now=self.now)
        session2 = AsyncMock()
        session2.add = MagicMock()
        session2.execute.side_effect = [
            _scalar_result(UserRole.RIDER),
            _scalar_result(self.rider_id),
            _first_result((order2.id, self.rider_id)),
            _scalar_result(order2),
            _scalar_result(rider2),
            _scalar_result(offer2),
            _scalar_result(self.now),
            _scalars_result([]),
        ]
        session2.commit.side_effect = _make_integrity_error("unexpected_constraint", "23505")
        with (
            patch("app.modules.riders.service.get_settings", return_value=self.settings),
            self.assertRaises(IntegrityError),
        ):
            await accept_rider_offer(session2, self.actor, self.rider_id, offer2.id)
        session2.rollback.assert_awaited_once()

    async def test_accept_offer_http_auth_and_error_format(self) -> None:
        settings = Settings(_env_file=None, jwt_secret="unit-test-rider-offers-jwt-secret")
        app = create_app()
        session = AsyncMock()

        async def _override_db():
            yield session

        app.dependency_overrides[get_db_session] = _override_db
        cust_tok = create_access_token(str(uuid.uuid4()), UserRole.CUSTOMER, settings=settings)
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            with patch("app.core.security.get_settings", return_value=settings):
                r_unauth = await client.get(f"/api/riders/{self.rider_id}/offers")
                r_cust = await client.get(
                    f"/api/riders/{self.rider_id}/offers",
                    headers={"Authorization": f"Bearer {cust_tok}"},
                )

        self.assertEqual(r_unauth.status_code, 401)
        self.assertIn("error", r_unauth.json())
        self.assertEqual(r_cust.status_code, 403)
        self.assertEqual(r_cust.json()["error"]["code"], "INSUFFICIENT_ROLE")
