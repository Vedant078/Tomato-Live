"""initial schema

Revision ID: ee6f70fa93ec
Revises: 
Create Date: 2026-12-24 19:46:57.167990
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'ee6f70fa93ec'
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _enum_types() -> dict[str, postgresql.ENUM]:
    return {
        "actor_role": postgresql.ENUM(
            "customer", "restaurant", "rider", "admin", name="actor_role", create_type=False
        ),
        "order_status": postgresql.ENUM(
            "PLACED",
            "ACCEPTED",
            "READY",
            "PICKED_UP",
            "DELIVERED",
            "CANCELLED",
            name="order_status",
            create_type=False,
        ),
        "payment_status": postgresql.ENUM(
            "PENDING", "SUCCEEDED", "FAILED", name="payment_status", create_type=False
        ),
        "dispatch_offer_status": postgresql.ENUM(
            "PENDING",
            "ACCEPTED",
            "EXPIRED",
            "REJECTED",
            "CANCELLED",
            name="dispatch_offer_status",
            create_type=False,
        ),
    }


def upgrade() -> None:
    enums = _enum_types()
    bind = op.get_bind()
    for enum_type in enums.values():
        enum_type.create(bind, checkfirst=True)

    op.create_table(
        'actors',
        sa.Column('id', sa.UUID(), nullable=False),
        sa.Column('role', enums['actor_role'], nullable=False),
    sa.Column('email', sa.String(length=255), nullable=True),
    sa.Column('name', sa.String(length=255), nullable=True),
    sa.Column('password_hash', sa.Text(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_actors')),
    sa.UniqueConstraint('email', name=op.f('uq_actors_email'))
    )
    op.create_index(op.f('ix_actors_role'), 'actors', ['role'], unique=False)
    op.create_table('restaurants',
    sa.Column('id', sa.UUID(), nullable=False),
    sa.Column('name', sa.String(length=255), nullable=False),
    sa.Column('lat', sa.Double(), nullable=False),
    sa.Column('lng', sa.Double(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['id'], ['actors.id'], name=op.f('fk_restaurants_id_actors'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_restaurants'))
    )
    op.create_table('riders',
    sa.Column('id', sa.UUID(), nullable=False),
    sa.Column('capacity', sa.Integer(), server_default='2', nullable=False),
    sa.Column('active_order_count', sa.Integer(), server_default='0', nullable=False),
    sa.Column('is_online', sa.Boolean(), server_default=sa.text('false'), nullable=False),
    sa.Column('last_lat', sa.Double(), nullable=True),
    sa.Column('last_lng', sa.Double(), nullable=True),
    sa.Column('last_seen_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.CheckConstraint('active_order_count <= capacity', name=op.f('ck_riders_active_order_count_lte_capacity')),
    sa.CheckConstraint('active_order_count >= 0', name=op.f('ck_riders_active_order_count_non_negative')),
    sa.CheckConstraint('capacity > 0', name=op.f('ck_riders_capacity_positive')),
    sa.ForeignKeyConstraint(['id'], ['actors.id'], name=op.f('fk_riders_id_actors'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_riders'))
    )
    op.create_index(op.f('ix_riders_is_online'), 'riders', ['is_online'], unique=False)
    op.create_index(op.f('ix_riders_last_seen_at'), 'riders', ['last_seen_at'], unique=False)
    op.create_table('orders',
    sa.Column('id', sa.UUID(), nullable=False),
    sa.Column('customer_id', sa.UUID(), nullable=False),
    sa.Column('restaurant_id', sa.UUID(), nullable=False),
    sa.Column('rider_id', sa.UUID(), nullable=True),
    sa.Column('status', enums['order_status'], server_default='PLACED', nullable=False),
    sa.Column('payment_status', enums['payment_status'], server_default='PENDING', nullable=False),
    sa.Column('total', sa.Numeric(precision=10, scale=2), nullable=False),
    sa.Column('items', postgresql.JSONB(astext_type=sa.Text()), server_default=sa.text("'[]'::jsonb"), nullable=False),
    sa.Column('delivery_lat', sa.Double(), nullable=False),
    sa.Column('delivery_lng', sa.Double(), nullable=False),
    sa.Column('pickup_lat', sa.Double(), nullable=False),
    sa.Column('pickup_lng', sa.Double(), nullable=False),
    sa.Column('eta_seconds', sa.Integer(), nullable=True),
    sa.Column('delay_reason', sa.Text(), nullable=True),
    sa.Column('cancel_reason', sa.Text(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('paid_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('accepted_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('ready_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('picked_up_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('delivered_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('cancelled_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.CheckConstraint('eta_seconds IS NULL OR eta_seconds >= 0', name=op.f('ck_orders_eta_seconds_non_negative')),
    sa.CheckConstraint('total > 0', name=op.f('ck_orders_total_positive')),
    sa.ForeignKeyConstraint(['customer_id'], ['actors.id'], name=op.f('fk_orders_customer_id_actors'), ondelete='RESTRICT'),
    sa.ForeignKeyConstraint(['restaurant_id'], ['restaurants.id'], name=op.f('fk_orders_restaurant_id_restaurants'), ondelete='RESTRICT'),
    sa.ForeignKeyConstraint(['rider_id'], ['riders.id'], name=op.f('fk_orders_rider_id_riders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_orders'))
    )
    op.create_index(op.f('ix_orders_created_at'), 'orders', ['created_at'], unique=False)
    op.create_index(op.f('ix_orders_customer_id'), 'orders', ['customer_id'], unique=False)
    op.create_index(op.f('ix_orders_payment_status'), 'orders', ['payment_status'], unique=False)
    op.create_index(op.f('ix_orders_restaurant_id'), 'orders', ['restaurant_id'], unique=False)
    op.create_index(op.f('ix_orders_rider_id'), 'orders', ['rider_id'], unique=False)
    op.create_index(op.f('ix_orders_status'), 'orders', ['status'], unique=False)
    op.create_table('dispatch_offers',
    sa.Column('id', sa.UUID(), nullable=False),
    sa.Column('order_id', sa.UUID(), nullable=False),
    sa.Column('rider_id', sa.UUID(), nullable=False),
    sa.Column('status', enums['dispatch_offer_status'], server_default='PENDING', nullable=False),
    sa.Column('distance_km', sa.Double(), nullable=False),
    sa.Column('attempt_number', sa.Integer(), server_default='1', nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('responded_at', sa.DateTime(timezone=True), nullable=True),
    sa.CheckConstraint('attempt_number > 0', name=op.f('ck_dispatch_offers_attempt_number_positive')),
    sa.ForeignKeyConstraint(['order_id'], ['orders.id'], name=op.f('fk_dispatch_offers_order_id_orders'), ondelete='RESTRICT'),
    sa.ForeignKeyConstraint(['rider_id'], ['riders.id'], name=op.f('fk_dispatch_offers_rider_id_riders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_dispatch_offers'))
    )
    op.create_index(op.f('ix_dispatch_offers_expires_at'), 'dispatch_offers', ['expires_at'], unique=False)
    op.create_index(op.f('ix_dispatch_offers_order_id'), 'dispatch_offers', ['order_id'], unique=False)
    op.create_index(op.f('ix_dispatch_offers_rider_id'), 'dispatch_offers', ['rider_id'], unique=False)
    op.create_index('ix_dispatch_offers_rider_status_expires', 'dispatch_offers', ['rider_id', 'status', 'expires_at'], unique=False)
    op.create_index(op.f('ix_dispatch_offers_status'), 'dispatch_offers', ['status'], unique=False)
    op.create_index('uq_offers_one_accepted_per_order', 'dispatch_offers', ['order_id'], unique=True, postgresql_where=sa.text("status = 'ACCEPTED'"))
    op.create_index('uq_offers_one_pending_per_order', 'dispatch_offers', ['order_id'], unique=True, postgresql_where=sa.text("status = 'PENDING'"))
    op.create_table('dispatch_outbox',
    sa.Column('id', sa.BigInteger(), autoincrement=True, nullable=False),
    sa.Column('order_id', sa.UUID(), nullable=False),
    sa.Column('published', sa.Boolean(), server_default=sa.text('false'), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('published_at', sa.DateTime(timezone=True), nullable=True),
    sa.ForeignKeyConstraint(['order_id'], ['orders.id'], name=op.f('fk_dispatch_outbox_order_id_orders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_dispatch_outbox'))
    )
    op.create_index(op.f('ix_dispatch_outbox_order_id'), 'dispatch_outbox', ['order_id'], unique=False)
    op.create_index('ix_dispatch_outbox_unpublished_id', 'dispatch_outbox', ['id'], unique=False, postgresql_where=sa.text('published = false'))
    op.create_table('idempotency_keys',
    sa.Column('actor_id', sa.UUID(), nullable=False),
    sa.Column('key', sa.String(length=255), nullable=False),
    sa.Column('request_hash', sa.String(length=64), nullable=False),
    sa.Column('status_code', sa.Integer(), nullable=False),
    sa.Column('response_body', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('order_id', sa.UUID(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['actor_id'], ['actors.id'], name=op.f('fk_idempotency_keys_actor_id_actors'), ondelete='RESTRICT'),
    sa.ForeignKeyConstraint(['order_id'], ['orders.id'], name=op.f('fk_idempotency_keys_order_id_orders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('actor_id', 'key', name=op.f('pk_idempotency_keys'))
    )
    op.create_index(op.f('ix_idempotency_keys_order_id'), 'idempotency_keys', ['order_id'], unique=False)
    op.create_table('order_events',
    sa.Column('id', sa.BigInteger(), autoincrement=True, nullable=False),
    sa.Column('order_id', sa.UUID(), nullable=False),
    sa.Column('actor_id', sa.UUID(), nullable=True),
    sa.Column('actor_role', sa.String(length=50), nullable=True),
    sa.Column('from_status', enums['order_status'], nullable=True),
    sa.Column('to_status', enums['order_status'], nullable=True),
    sa.Column('event_type', sa.String(length=100), nullable=False),
    sa.Column('metadata', postgresql.JSONB(astext_type=sa.Text()), server_default=sa.text("'{}'::jsonb"), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['actor_id'], ['actors.id'], name=op.f('fk_order_events_actor_id_actors'), ondelete='RESTRICT'),
    sa.ForeignKeyConstraint(['order_id'], ['orders.id'], name=op.f('fk_order_events_order_id_orders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_order_events'))
    )
    op.create_index(op.f('ix_order_events_actor_id'), 'order_events', ['actor_id'], unique=False)
    op.create_index(op.f('ix_order_events_created_at'), 'order_events', ['created_at'], unique=False)
    op.create_index(op.f('ix_order_events_event_type'), 'order_events', ['event_type'], unique=False)
    op.create_index(op.f('ix_order_events_order_id'), 'order_events', ['order_id'], unique=False)
    op.create_table('payment_events',
    sa.Column('event_id', sa.Text(), nullable=False),
    sa.Column('order_id', sa.UUID(), nullable=True),
    sa.Column('event_type', sa.String(length=100), nullable=False),
    sa.Column('amount', sa.Numeric(precision=10, scale=2), nullable=False),
    sa.Column('processed_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('payload', postgresql.JSONB(astext_type=sa.Text()), server_default=sa.text("'{}'::jsonb"), nullable=False),
    sa.ForeignKeyConstraint(['order_id'], ['orders.id'], name=op.f('fk_payment_events_order_id_orders'), ondelete='RESTRICT'),
    sa.PrimaryKeyConstraint('event_id', name=op.f('pk_payment_events'))
    )
    op.create_index(op.f('ix_payment_events_event_type'), 'payment_events', ['event_type'], unique=False)
    op.create_index(op.f('ix_payment_events_order_id'), 'payment_events', ['order_id'], unique=False)
    # ### end Alembic commands ###


def downgrade() -> None:
    # ### commands auto generated by Alembic - please adjust! ###
    op.drop_index(op.f('ix_payment_events_order_id'), table_name='payment_events')
    op.drop_index(op.f('ix_payment_events_event_type'), table_name='payment_events')
    op.drop_table('payment_events')
    op.drop_index(op.f('ix_order_events_order_id'), table_name='order_events')
    op.drop_index(op.f('ix_order_events_event_type'), table_name='order_events')
    op.drop_index(op.f('ix_order_events_created_at'), table_name='order_events')
    op.drop_index(op.f('ix_order_events_actor_id'), table_name='order_events')
    op.drop_table('order_events')
    op.drop_index(op.f('ix_idempotency_keys_order_id'), table_name='idempotency_keys')
    op.drop_table('idempotency_keys')
    op.drop_index('ix_dispatch_outbox_unpublished_id', table_name='dispatch_outbox', postgresql_where=sa.text('published = false'))
    op.drop_index(op.f('ix_dispatch_outbox_order_id'), table_name='dispatch_outbox')
    op.drop_table('dispatch_outbox')
    op.drop_index('uq_offers_one_pending_per_order', table_name='dispatch_offers', postgresql_where=sa.text("status = 'PENDING'"))
    op.drop_index('uq_offers_one_accepted_per_order', table_name='dispatch_offers', postgresql_where=sa.text("status = 'ACCEPTED'"))
    op.drop_index(op.f('ix_dispatch_offers_status'), table_name='dispatch_offers')
    op.drop_index('ix_dispatch_offers_rider_status_expires', table_name='dispatch_offers')
    op.drop_index(op.f('ix_dispatch_offers_rider_id'), table_name='dispatch_offers')
    op.drop_index(op.f('ix_dispatch_offers_order_id'), table_name='dispatch_offers')
    op.drop_index(op.f('ix_dispatch_offers_expires_at'), table_name='dispatch_offers')
    op.drop_table('dispatch_offers')
    op.drop_index(op.f('ix_orders_status'), table_name='orders')
    op.drop_index(op.f('ix_orders_rider_id'), table_name='orders')
    op.drop_index(op.f('ix_orders_restaurant_id'), table_name='orders')
    op.drop_index(op.f('ix_orders_payment_status'), table_name='orders')
    op.drop_index(op.f('ix_orders_customer_id'), table_name='orders')
    op.drop_index(op.f('ix_orders_created_at'), table_name='orders')
    op.drop_table('orders')
    op.drop_index(op.f('ix_riders_last_seen_at'), table_name='riders')
    op.drop_index(op.f('ix_riders_is_online'), table_name='riders')
    op.drop_table('riders')
    op.drop_table('restaurants')
    op.drop_index(op.f('ix_actors_role'), table_name='actors')
    op.drop_table('actors')

    bind = op.get_bind()
    for enum_type in reversed(list(_enum_types().values())):
        enum_type.drop(bind, checkfirst=True)
