"""Unit tests for M3 order retrieval, state machine transitions, cancellation, and outbox."""

from __future__ import annotations

import unittest
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

import httpx

from app.config import Settings
from app.core.security import UserRole, create_access_token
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
from app.db.session import get_db_session
from app.main import create_app
from app.redis_client.client import get_redis_client


def _make_settings() -> Settings:
    return Settings(_env_file=None, jwt_secret="unit-test-jwt-secret-key-for-orders-m3")


def _scalar_result(value: object) -> MagicMock:
    result = MagicMock()
    result.scalar_one_or_none.return_value = value
    return result


def _scalars_result(values: list[object]) -> MagicMock:
    result = MagicMock()
    scalars = MagicMock()
    scalars.all.return_value = values
    result.scalars.return_value = scalars
    return result


class _FakeSession:
    def __init__(self, results: list[object]) -> None:
        self._results = list(results)
        self.added: list[object] = []
        self.commit = AsyncMock(return_value=None)
        self.rollback = AsyncMock(return_value=None)

    async def execute(self, _stmt: object) -> MagicMock:
        item = self._results.pop(0)
        if isinstance(item, list):
            return _scalars_result(item)
        return _scalar_result(item)

    def add(self, obj: object) -> None:
        self.added.append(obj)


class TestOrderStateMachineUnit(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = _make_settings()
        self.customer_id = uuid.uuid4()
        self.other_customer_id = uuid.uuid4()
        self.restaurant_id = uuid.uuid4()
        self.other_restaurant_id = uuid.uuid4()
        self.rider_id = uuid.uuid4()
        self.other_rider_id = uuid.uuid4()
        self.admin_id = uuid.uuid4()
        self.order_id = uuid.uuid4()

        self.customer_tok = create_access_token(
            str(self.customer_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.other_customer_tok = create_access_token(
            str(self.other_customer_id), UserRole.CUSTOMER, settings=self.settings
        )
        self.rest_tok = create_access_token(
            str(self.restaurant_id), UserRole.RESTAURANT, settings=self.settings
        )
        self.other_rest_tok = create_access_token(
            str(self.other_restaurant_id), UserRole.RESTAURANT, settings=self.settings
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
        self.session = _FakeSession([])

        async def _override_db():
            yield self.session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_redis_client] = lambda: None
        transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.app.dependency_overrides.clear()

    def _make_order(
        self,
        *,
        status: OrderStatus = OrderStatus.PLACED,
        payment_status: PaymentStatus = PaymentStatus.PENDING,
        rider_id: uuid.UUID | None = None,
    ) -> Order:
        return Order(
            id=self.order_id,
            customer_id=self.customer_id,
            restaurant_id=self.restaurant_id,
            rider_id=rider_id,
            status=status,
            payment_status=payment_status,
            total=Decimal("199.90"),
            items=[
                {
                    "name": "Biryani",
                    "unit_price": "199.90",
                    "quantity": 1,
                    "line_total": "199.90",
                }
            ],
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            delivery_lat=12.975,
            delivery_lng=77.599,
            created_at=datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC),
            updated_at=datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC),
        )

    async def _get(self, token: str) -> httpx.Response:
        with patch("app.core.security.get_settings", return_value=self.settings):
            return await self.client.get(
                f"/api/orders/{self.order_id}",
                headers={"Authorization": f"Bearer {token}"},
            )

    async def _transition(
        self, token: str, status: str, reason: str | None = None
    ) -> httpx.Response:
        body: dict[str, str] = {"status": status}
        if reason is not None:
            body["reason"] = reason
        with patch("app.core.security.get_settings", return_value=self.settings):
            return await self.client.post(
                f"/api/orders/{self.order_id}/status",
                json=body,
                headers={"Authorization": f"Bearer {token}"},
            )

    # --- Retrieval tests ---

    async def test_get_order_authorization_matrix(self) -> None:
        order = self._make_order(rider_id=self.rider_id)
        allowed = [self.customer_tok, self.rest_tok, self.rider_tok, self.admin_tok]
        for tok in allowed:
            self.session = _FakeSession([order])
            res = await self._get(tok)
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.json()["id"], str(self.order_id))
            self.assertEqual(res.json()["total"], "199.90")

        denied = [self.other_customer_tok, self.other_rest_tok, self.other_rider_tok]
        for tok in denied:
            self.session = _FakeSession([order])
            res = await self._get(tok)
            self.assertEqual(res.status_code, 403)
            self.assertEqual(res.json()["error"]["code"], "FORBIDDEN")

    async def test_get_order_missing_returns_404(self) -> None:
        self.session = _FakeSession([None])
        res = await self._get(self.admin_tok)
        self.assertEqual(res.status_code, 404)
        self.assertEqual(res.json()["error"]["code"], "ORDER_NOT_FOUND")

    # --- Transition & payment gate tests ---

    async def test_unpaid_order_cannot_be_accepted(self) -> None:
        order = self._make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.PENDING)
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res = await self._transition(self.rest_tok, "ACCEPTED")
        self.assertEqual(res.status_code, 409)
        self.assertEqual(res.json()["error"]["code"], "PAYMENT_REQUIRED")
        self.assertEqual(order.status, OrderStatus.PLACED)
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()

    async def test_accepted_does_not_create_outbox_but_ready_creates_exactly_one(self) -> None:
        order = self._make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.SUCCEEDED)
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res_acc = await self._transition(self.rest_tok, "ACCEPTED")
        self.assertEqual(res_acc.status_code, 200)
        self.assertEqual(res_acc.json()["status"], "ACCEPTED")
        self.assertIsNotNone(res_acc.json()["accepted_at"])
        self.assertEqual([o for o in self.session.added if isinstance(o, DispatchOutbox)], [])
        self.assertEqual(len([o for o in self.session.added if isinstance(o, OrderEvent)]), 1)

        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res_rdy = await self._transition(self.rest_tok, "READY")
        self.assertEqual(res_rdy.status_code, 200)
        self.assertEqual(res_rdy.json()["status"], "READY")
        self.assertIsNotNone(res_rdy.json()["ready_at"])
        outboxes = [o for o in self.session.added if isinstance(o, DispatchOutbox)]
        self.assertEqual(len(outboxes), 1)
        self.assertFalse(outboxes[0].published)
        self.assertEqual(outboxes[0].order_id, self.order_id)

        # Duplicate READY fails cleanly with 409 and zero extra outbox records.
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res_dup = await self._transition(self.rest_tok, "READY")
        self.assertEqual(res_dup.status_code, 409)
        self.assertEqual(res_dup.json()["error"]["code"], "INVALID_STATE_TRANSITION")
        self.assertEqual(self.session.added, [])

    async def test_skipped_terminal_and_unauthorized_transitions_rejected(self) -> None:
        # Skip PLACED -> READY
        order = self._make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.SUCCEEDED)
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res_skip = await self._transition(self.rest_tok, "READY")
        self.assertEqual(res_skip.status_code, 409)
        self.assertEqual(res_skip.json()["error"]["code"], "INVALID_STATE_TRANSITION")

        # Customer cannot accept own order
        self.session = _FakeSession([UserRole.CUSTOMER, order])
        res_cust = await self._transition(self.customer_tok, "ACCEPTED")
        self.assertEqual(res_cust.status_code, 403)

        # Non-owner restaurant cannot transition
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        res_other_rest = await self._transition(self.other_rest_tok, "ACCEPTED")
        self.assertEqual(res_other_rest.status_code, 403)

        # Terminal states reject all further transitions
        for term_status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
            term_order = self._make_order(status=term_status, rider_id=self.rider_id)
            self.session = _FakeSession([UserRole.ADMIN, term_order])
            res_term = await self._transition(self.admin_tok, "CANCELLED")
            self.assertEqual(res_term.status_code, 409)
            self.assertEqual(res_term.json()["error"]["code"], "INVALID_STATE_TRANSITION")

    # --- Cancellation & rider capacity tests ---

    async def test_cancellation_role_matrix(self) -> None:
        # Customer can cancel PLACED
        order_placed = self._make_order(status=OrderStatus.PLACED)
        self.session = _FakeSession([UserRole.CUSTOMER, order_placed, []])
        res_ok = await self._transition(self.customer_tok, "CANCELLED", reason="Changed mind")
        self.assertEqual(res_ok.status_code, 200)
        self.assertEqual(res_ok.json()["status"], "CANCELLED")
        self.assertEqual(res_ok.json()["cancel_reason"], "Changed mind")

        # Customer cannot cancel ACCEPTED
        order_acc = self._make_order(status=OrderStatus.ACCEPTED)
        self.session = _FakeSession([UserRole.CUSTOMER, order_acc])
        res_deny = await self._transition(self.customer_tok, "CANCELLED")
        self.assertEqual(res_deny.status_code, 403)

        # Restaurant can cancel ACCEPTED and READY
        self.session = _FakeSession([UserRole.RESTAURANT, order_acc, []])
        self.assertEqual((await self._transition(self.rest_tok, "CANCELLED")).status_code, 200)

        order_ready = self._make_order(status=OrderStatus.READY)
        self.session = _FakeSession([UserRole.RESTAURANT, order_ready, []])
        self.assertEqual((await self._transition(self.rest_tok, "CANCELLED")).status_code, 200)

        # Non-admin cannot cancel PICKED_UP; admin can
        order_picked = self._make_order(status=OrderStatus.PICKED_UP, rider_id=self.rider_id)
        self.session = _FakeSession([UserRole.RESTAURANT, order_picked])
        self.assertEqual((await self._transition(self.rest_tok, "CANCELLED")).status_code, 403)

        rider = Rider(id=self.rider_id, capacity=2, active_order_count=1, is_online=True)
        pending_offer = DispatchOffer(
            id=uuid.uuid4(),
            order_id=self.order_id,
            rider_id=self.other_rider_id,
            status=DispatchOfferStatus.PENDING,
            distance_km=1.2,
            attempt_number=1,
            expires_at=datetime(2026, 12, 25, 10, 5, 0, tzinfo=UTC),
        )
        self.session = _FakeSession([UserRole.ADMIN, order_picked, rider, [pending_offer]])
        res_admin = await self._transition(self.admin_tok, "CANCELLED", reason="Ops override")
        self.assertEqual(res_admin.status_code, 200)
        self.assertEqual(rider.active_order_count, 0)
        self.assertEqual(pending_offer.status, DispatchOfferStatus.CANCELLED)
        self.assertIsNotNone(pending_offer.responded_at)

    async def test_commit_failure_rolls_back_ready_transition_and_outbox(self) -> None:
        order = self._make_order(
            status=OrderStatus.ACCEPTED, payment_status=PaymentStatus.SUCCEEDED
        )
        self.session = _FakeSession([UserRole.RESTAURANT, order])
        self.session.commit = AsyncMock(side_effect=RuntimeError("db failure secret"))
        res = await self._transition(self.rest_tok, "READY")
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "INTERNAL_SERVER_ERROR")
        self.assertNotIn("db failure secret", res.text)
        self.session.rollback.assert_awaited_once()

    async def test_missing_or_mismatched_actor_on_status_transition_returns_401(self) -> None:
        for db_role in (None, UserRole.CUSTOMER):
            self.session = _FakeSession([db_role])
            res = await self._transition(self.admin_tok, "CANCELLED")
            self.assertEqual(res.status_code, 401)
            self.assertEqual(res.json()["error"]["code"], "INVALID_TOKEN")
            self.session.commit.assert_not_awaited()

    async def test_unassigned_rider_cannot_pickup(self) -> None:
        order_ready = self._make_order(
            status=OrderStatus.READY,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=self.rider_id,
        )
        self.session = _FakeSession([UserRole.RIDER, order_ready])
        res_other = await self._transition(self.other_rider_tok, "PICKED_UP")
        self.assertEqual(res_other.status_code, 403)

    async def test_release_rider_capacity_decrements_from_one_to_zero(self) -> None:
        order_picked = self._make_order(
            status=OrderStatus.PICKED_UP,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=self.rider_id,
        )
        rider = Rider(id=self.rider_id, capacity=2, active_order_count=1, is_online=True)
        self.session = _FakeSession([UserRole.RIDER, order_picked, rider])
        res = await self._transition(self.rider_tok, "DELIVERED")
        self.assertEqual(res.status_code, 200)
        self.assertEqual(rider.active_order_count, 0)
        self.session.commit.assert_awaited_once()

    async def test_zero_capacity_rider_rolls_back_and_returns_consistency_error(self) -> None:
        # Cancel with active_order_count == 0 must fail and roll back.
        order_ready = self._make_order(
            status=OrderStatus.READY,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=self.rider_id,
        )
        rider_zero = Rider(id=self.rider_id, capacity=2, active_order_count=0, is_online=True)
        self.session = _FakeSession([UserRole.ADMIN, order_ready, rider_zero])
        res_cancel = await self._transition(self.admin_tok, "CANCELLED", reason="Should fail")
        self.assertEqual(res_cancel.status_code, 500)
        self.assertEqual(res_cancel.json()["error"]["code"], "RIDER_CAPACITY_INCONSISTENT")
        self.assertEqual(rider_zero.active_order_count, 0)
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()

        # Deliver with active_order_count == 0 must fail and roll back.
        order_picked = self._make_order(
            status=OrderStatus.PICKED_UP,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=self.rider_id,
        )
        self.session = _FakeSession([UserRole.RIDER, order_picked, rider_zero])
        res_del = await self._transition(self.rider_tok, "DELIVERED")
        self.assertEqual(res_del.status_code, 500)
        self.assertEqual(res_del.json()["error"]["code"], "RIDER_CAPACITY_INCONSISTENT")
        self.assertEqual(rider_zero.active_order_count, 0)
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()

    async def test_missing_assigned_rider_rolls_back_with_consistency_error(self) -> None:
        order_ready = self._make_order(
            status=OrderStatus.READY,
            payment_status=PaymentStatus.SUCCEEDED,
            rider_id=self.rider_id,
        )
        self.session = _FakeSession([UserRole.ADMIN, order_ready, None])
        res = await self._transition(self.admin_tok, "CANCELLED")
        self.assertEqual(res.status_code, 500)
        self.assertEqual(res.json()["error"]["code"], "RIDER_CAPACITY_INCONSISTENT")
        self.session.commit.assert_not_awaited()
        self.session.rollback.assert_awaited_once()

    async def test_extra_fields_rejected_on_status_request(self) -> None:
        with patch("app.core.security.get_settings", return_value=self.settings):
            res = await self.client.post(
                f"/api/orders/{self.order_id}/status",
                json={"status": "ACCEPTED", "payment_status": "SUCCEEDED"},
                headers={"Authorization": f"Bearer {self.rest_tok}"},
            )
        self.assertEqual(res.status_code, 422)
        self.assertEqual(res.json()["error"]["code"], "VALIDATION_ERROR")


if __name__ == "__main__":
    unittest.main()
