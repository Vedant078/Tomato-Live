"""PostgreSQL 16 integration tests verifying real DB constraints and partial unique indexes.

Runs when TEST_DATABASE_URL is set (pointing to a migrated PostgreSQL 16 database).
Every test executes inside a transaction that rolls back at teardown, leaving no test data.
"""

from __future__ import annotations

import os
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.security import UserRole
from app.db.models import (
    Actor,
    DispatchOffer,
    DispatchOfferStatus,
    IdempotencyKey,
    Order,
    PaymentEvent,
    Restaurant,
    Rider,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


@unittest.skipUnless(TEST_DATABASE_URL, "Set TEST_DATABASE_URL to run PostgreSQL constraint tests")
class TestPostgresConstraints(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        assert TEST_DATABASE_URL is not None
        self.engine = create_async_engine(TEST_DATABASE_URL, poolclass=NullPool)
        self.conn = await self.engine.connect()
        self.trans = await self.conn.begin()
        self.session = AsyncSession(bind=self.conn, expire_on_commit=False)

    async def asyncTearDown(self) -> None:
        await self.session.close()
        await self.trans.rollback()
        await self.conn.close()
        await self.engine.dispose()

    async def _seed_core_entities(self) -> tuple[Actor, Actor, Restaurant, Rider, Order]:
        customer = Actor(role=UserRole.CUSTOMER)
        customer_2 = Actor(role=UserRole.CUSTOMER)
        rest_actor = Actor(role=UserRole.RESTAURANT)
        rider_actor = Actor(role=UserRole.RIDER)
        self.session.add_all([customer, customer_2, rest_actor, rider_actor])
        await self.session.flush()

        restaurant = Restaurant(id=rest_actor.id, name="Test Kitchen", lat=12.9716, lng=77.5946)
        rider = Rider(id=rider_actor.id, capacity=2, active_order_count=0, is_online=True)
        self.session.add_all([restaurant, rider])
        await self.session.flush()

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            total=Decimal("199.90"),
            items=[{"name": "Biryani", "unit_price": "199.90", "quantity": 1}],
            delivery_lat=12.975,
            delivery_lng=77.599,
            pickup_lat=12.9716,
            pickup_lng=77.5946,
        )
        self.session.add(order)
        await self.session.flush()
        return customer, customer_2, restaurant, rider, order

    async def test_rider_capacity_check_constraints_enforced(self) -> None:
        cases = [
            {"capacity": 0, "active_order_count": 0},
            {"capacity": 2, "active_order_count": -1},
            {"capacity": 2, "active_order_count": 3},
        ]
        for kwargs in cases:
            with self.assertRaises(IntegrityError):
                async with self.session.begin_nested():
                    actor = Actor(role=UserRole.RIDER)
                    self.session.add(actor)
                    await self.session.flush()
                    self.session.add(Rider(id=actor.id, **kwargs))
                    await self.session.flush()

    async def test_dispatch_offer_partial_unique_indexes_enforced(self) -> None:
        _, _, _, rider, order = await self._seed_core_entities()
        rider_actor_2 = Actor(role=UserRole.RIDER)
        self.session.add(rider_actor_2)
        await self.session.flush()
        rider_2 = Rider(id=rider_actor_2.id, capacity=2, active_order_count=0, is_online=True)
        self.session.add(rider_2)
        await self.session.flush()

        expires = datetime.now(tz=UTC) + timedelta(seconds=30)

        # Multiple EXPIRED offers for the same order are allowed.
        self.session.add_all(
            [
                DispatchOffer(
                    order_id=order.id,
                    rider_id=rider.id,
                    status=DispatchOfferStatus.EXPIRED,
                    distance_km=1.2,
                    attempt_number=1,
                    expires_at=expires,
                ),
                DispatchOffer(
                    order_id=order.id,
                    rider_id=rider_2.id,
                    status=DispatchOfferStatus.EXPIRED,
                    distance_km=2.0,
                    attempt_number=2,
                    expires_at=expires,
                ),
            ]
        )
        await self.session.flush()

        # Exactly one PENDING offer per order.
        self.session.add(
            DispatchOffer(
                order_id=order.id,
                rider_id=rider.id,
                status=DispatchOfferStatus.PENDING,
                distance_km=1.2,
                attempt_number=3,
                expires_at=expires,
            )
        )
        await self.session.flush()
        with self.assertRaises(IntegrityError):
            async with self.session.begin_nested():
                self.session.add(
                    DispatchOffer(
                        order_id=order.id,
                        rider_id=rider_2.id,
                        status=DispatchOfferStatus.PENDING,
                        distance_km=1.5,
                        attempt_number=4,
                        expires_at=expires,
                    )
                )
                await self.session.flush()

        # Exactly one ACCEPTED offer per order.
        self.session.add(
            DispatchOffer(
                order_id=order.id,
                rider_id=rider.id,
                status=DispatchOfferStatus.ACCEPTED,
                distance_km=1.2,
                attempt_number=5,
                expires_at=expires,
            )
        )
        await self.session.flush()
        with self.assertRaises(IntegrityError):
            async with self.session.begin_nested():
                self.session.add(
                    DispatchOffer(
                        order_id=order.id,
                        rider_id=rider_2.id,
                        status=DispatchOfferStatus.ACCEPTED,
                        distance_km=1.5,
                        attempt_number=6,
                        expires_at=expires,
                    )
                )
                await self.session.flush()

    async def test_decimal_precision_and_payment_event_dedupe(self) -> None:
        _, _, _, _, order = await self._seed_core_entities()
        await self.session.refresh(order)
        self.assertIsInstance(order.total, Decimal)
        self.assertEqual(order.total, Decimal("199.90"))

        event_id = f"evt_{uuid.uuid4().hex}"
        self.session.add(
            PaymentEvent(
                event_id=event_id,
                order_id=order.id,
                event_type="payment.succeeded",
                amount=Decimal("199.90"),
                payload={"id": event_id},
            )
        )
        await self.session.flush()

        with self.assertRaises(IntegrityError):
            async with self.session.begin_nested():
                self.session.add(
                    PaymentEvent(
                        event_id=event_id,
                        order_id=order.id,
                        event_type="payment.succeeded",
                        amount=Decimal("199.90"),
                        payload={"id": event_id},
                    )
                )
                await self.session.flush()

    async def test_idempotency_composite_pk_and_restrict_delete(self) -> None:
        customer, customer_2, _, _, order = await self._seed_core_entities()

        # Same key allowed for two different actors.
        self.session.add_all(
            [
                IdempotencyKey(
                    actor_id=customer.id,
                    key="order-key-1",
                    request_hash="a" * 64,
                    status_code=201,
                    response_body={"id": str(order.id)},
                    order_id=order.id,
                ),
                IdempotencyKey(
                    actor_id=customer_2.id,
                    key="order-key-1",
                    request_hash="b" * 64,
                    status_code=201,
                    response_body={"id": str(order.id)},
                    order_id=order.id,
                ),
            ]
        )
        await self.session.flush()

        # Duplicate (actor_id, key) for same actor is rejected.
        with self.assertRaises(IntegrityError):
            async with self.session.begin_nested():
                self.session.add(
                    IdempotencyKey(
                        actor_id=customer.id,
                        key="order-key-1",
                        request_hash="a" * 64,
                        status_code=201,
                        response_body={"id": str(order.id)},
                        order_id=order.id,
                    )
                )
                await self.session.flush()

        # Deleting an actor referenced by orders is blocked by ON DELETE RESTRICT.
        with self.assertRaises(IntegrityError):
            async with self.session.begin_nested():
                await self.session.execute(delete(Actor).where(Actor.id == customer.id))
                await self.session.flush()


if __name__ == "__main__":
    unittest.main()
