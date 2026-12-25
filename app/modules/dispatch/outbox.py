"""Transactional outbox publisher for reliable at-least-once Redis dispatch enqueueing."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DispatchOutbox
from app.redis_client.queue import enqueue_dispatch_job

logger = logging.getLogger(__name__)


async def publish_outbox_batch(
    session: AsyncSession,
    redis_client: Redis,
    *,
    batch_size: int = 100,
) -> int:
    """Claim unpublished outbox rows with SKIP LOCKED and publish them to Redis.

    At-least-once semantics:
    - PostgreSQL and Redis do not share one atomic transaction. If the worker crashes
      after Redis publication succeeds but before `session.commit()`, the row remains
      unpublished and will be republished on retry. Dispatch job handling is idempotent
      and protected by PostgreSQL's partial unique indexes on `dispatch_offers`.
    - Multiple publisher workers can run concurrently without claiming the same row.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    published_count = 0
    try:
        rows = (
            await session.execute(
                select(DispatchOutbox)
                .where(DispatchOutbox.published.is_(False))
                .order_by(DispatchOutbox.id)
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
        ).scalars().all()

        if not rows:
            await session.rollback()
            return 0

        now = datetime.now(tz=UTC)
        for row in rows:
            try:
                await enqueue_dispatch_job(redis_client, row.order_id)
            except Exception as exc:
                logger.error(
                    "Failed to publish dispatch outbox row to Redis",
                    extra={
                        "outbox_id": row.id,
                        "order_id": str(row.order_id),
                        "error_type": type(exc).__name__,
                    },
                )
                # Commit rows that already succeeded so they aren't unnecessarily re-sent;
                # leave the failing row and any remaining rows unpublished for retry.
                if published_count > 0:
                    await session.commit()
                    return published_count
                await session.rollback()
                raise
            row.published = True
            row.published_at = now
            published_count += 1

        await session.commit()
    except Exception:
        await session.rollback()
        raise

    logger.info("Published dispatch outbox batch", extra={"published_count": published_count})
    return published_count
