"""Unit tests validating SQLAlchemy ORM metadata, constraints, types, and session config."""

from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, patch

from sqlalchemy import BigInteger, Numeric, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import models  # noqa: F401
from app.db.base import Base
from app.db.session import AsyncSessionLocal, get_db_session


class TestDatabaseMetadata(unittest.TestCase):
    def test_all_nine_tables_registered(self) -> None:
        expected = {
            "actors",
            "restaurants",
            "riders",
            "orders",
            "dispatch_offers",
            "order_events",
            "payment_events",
            "idempotency_keys",
            "dispatch_outbox",
        }
        self.assertEqual(set(Base.metadata.tables.keys()), expected)

    def test_primary_key_configurations(self) -> None:
        tables = Base.metadata.tables

        for uuid_table in ("actors", "restaurants", "riders", "orders", "dispatch_offers"):
            pk_cols = list(tables[uuid_table].primary_key.columns)
            self.assertEqual([c.name for c in pk_cols], ["id"])
            self.assertIsInstance(pk_cols[0].type, UUID)

        for bigint_table in ("order_events", "dispatch_outbox"):
            pk_cols = list(tables[bigint_table].primary_key.columns)
            self.assertEqual([c.name for c in pk_cols], ["id"])
            self.assertIsInstance(pk_cols[0].type, BigInteger)

        payment_pk = list(tables["payment_events"].primary_key.columns)
        self.assertEqual([c.name for c in payment_pk], ["event_id"])
        self.assertIsInstance(payment_pk[0].type, Text)

        idem_pk = [c.name for c in tables["idempotency_keys"].primary_key.columns]
        self.assertEqual(idem_pk, ["actor_id", "key"])

    def test_rider_capacity_check_constraints(self) -> None:
        riders = Base.metadata.tables["riders"]
        checks = {
            c.name: str(c.sqltext)
            for c in riders.constraints
            if c.__class__.__name__ == "CheckConstraint"
        }
        self.assertIn("ck_riders_capacity_positive", checks)
        self.assertIn("capacity > 0", checks["ck_riders_capacity_positive"])
        self.assertIn("ck_riders_active_order_count_non_negative", checks)
        self.assertIn(
            "active_order_count >= 0",
            checks["ck_riders_active_order_count_non_negative"],
        )
        self.assertIn("ck_riders_active_order_count_lte_capacity", checks)
        self.assertIn(
            "active_order_count <= capacity",
            checks["ck_riders_active_order_count_lte_capacity"],
        )

    def test_dispatch_offer_partial_unique_indexes(self) -> None:
        offers = Base.metadata.tables["dispatch_offers"]
        indexes = {idx.name: idx for idx in offers.indexes}

        accepted_idx = indexes["uq_offers_one_accepted_per_order"]
        self.assertTrue(accepted_idx.unique)
        self.assertEqual([c.name for c in accepted_idx.columns], ["order_id"])
        where_accepted = str(accepted_idx.dialect_options["postgresql"]["where"])
        self.assertIn("ACCEPTED", where_accepted)

        pending_idx = indexes["uq_offers_one_pending_per_order"]
        self.assertTrue(pending_idx.unique)
        self.assertEqual([c.name for c in pending_idx.columns], ["order_id"])
        where_pending = str(pending_idx.dialect_options["postgresql"]["where"])
        self.assertIn("PENDING", where_pending)

    def test_numeric_money_columns_use_precision_10_scale_2(self) -> None:
        orders_total = Base.metadata.tables["orders"].c.total.type
        self.assertIsInstance(orders_total, Numeric)
        self.assertEqual(orders_total.precision, 10)
        self.assertEqual(orders_total.scale, 2)

        payment_amount = Base.metadata.tables["payment_events"].c.amount.type
        self.assertIsInstance(payment_amount, Numeric)
        self.assertEqual(payment_amount.precision, 10)
        self.assertEqual(payment_amount.scale, 2)

    def test_jsonb_columns(self) -> None:
        tables = Base.metadata.tables
        self.assertIsInstance(tables["orders"].c["items"].type, JSONB)
        self.assertIsInstance(tables["order_events"].c.metadata.type, JSONB)
        self.assertIsInstance(tables["payment_events"].c.payload.type, JSONB)
        self.assertIsInstance(tables["idempotency_keys"].c.response_body.type, JSONB)

    def test_foreign_keys_restrict_deletes(self) -> None:
        tables = Base.metadata.tables
        expected_fks = {
            "restaurants": {"id": "actors.id"},
            "riders": {"id": "actors.id"},
            "orders": {
                "customer_id": "actors.id",
                "restaurant_id": "restaurants.id",
                "rider_id": "riders.id",
            },
            "dispatch_offers": {"order_id": "orders.id", "rider_id": "riders.id"},
            "order_events": {"order_id": "orders.id", "actor_id": "actors.id"},
            "payment_events": {"order_id": "orders.id"},
            "idempotency_keys": {"actor_id": "actors.id", "order_id": "orders.id"},
            "dispatch_outbox": {"order_id": "orders.id"},
        }
        for table_name, fk_map in expected_fks.items():
            actual = {}
            for fk in tables[table_name].foreign_keys:
                actual[fk.parent.name] = fk.target_fullname
                self.assertEqual(
                    fk.ondelete,
                    "RESTRICT",
                    f"Expected RESTRICT on {table_name}.{fk.parent.name}",
                )
            self.assertEqual(actual, fk_map)


class TestAsyncSessionConfig(unittest.IsolatedAsyncioTestCase):
    def test_session_factory_configuration(self) -> None:
        self.assertIs(AsyncSessionLocal.class_, AsyncSession)
        self.assertFalse(AsyncSessionLocal.kw.get("expire_on_commit", True))
        self.assertFalse(AsyncSessionLocal.kw.get("autoflush", True))

    async def test_get_db_session_rolls_back_on_exception(self) -> None:
        fake_session = AsyncMock(spec=AsyncSession)
        fake_cm = AsyncMock()
        fake_cm.__aenter__.return_value = fake_session
        fake_cm.__aexit__.return_value = False

        with patch("app.db.session.AsyncSessionLocal", return_value=fake_cm):
            gen = get_db_session()
            yielded = await anext(gen)
            self.assertIs(yielded, fake_session)
            with self.assertRaises(RuntimeError):
                await gen.athrow(RuntimeError("boom"))

        fake_session.rollback.assert_awaited_once()
        fake_cm.__aexit__.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
