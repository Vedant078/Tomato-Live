"""Async dispatch worker lifecycle loop (outbox publisher, expiry, retry, consumer)."""

from __future__ import annotations

import asyncio
import logging
import time

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.session import AsyncSessionLocal, engine
from app.modules.dispatch.outbox import publish_outbox_batch
from app.modules.dispatch.service import (
    dispatch_order,
    expire_overdue_offers,
    reconcile_ready_orders,
)
from app.redis_client.client import close_redis_client, get_redis_client, ping_redis
from app.redis_client.queue import pop_dispatch_job, promote_due_retries

logger = logging.getLogger(__name__)


class DispatchWorker:
    """Bounded polling worker that stays alive across transient DB/Redis failures."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        poll_interval_seconds: float = 1.0,
        reconcile_interval_seconds: float = 5.0,
        batch_size: int = 100,
    ) -> None:
        self._session_factory = session_factory
        self._poll_interval = poll_interval_seconds
        self._reconcile_interval = reconcile_interval_seconds
        self._batch_size = batch_size
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        """Signal the worker loop to exit gracefully after the current iteration."""
        self._stop_event.set()

    async def wait_for_dependencies(self, *, retry_delay_seconds: float = 2.0) -> bool:
        """Wait until both PostgreSQL and Redis respond, or until stop is requested."""
        while not self._stop_event.is_set():
            try:
                async with engine.connect() as conn:
                    await conn.execute(text("SELECT 1"))
                await ping_redis()
                return True
            except Exception as exc:
                logger.warning(
                    "Dispatch worker waiting for dependencies",
                    extra={"error_type": type(exc).__name__},
                )
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=retry_delay_seconds)
                except TimeoutError:
                    continue
        return False

    async def run_once(self, *, include_reconcile: bool = False) -> None:
        """Execute one bounded maintenance + dispatch iteration."""
        redis_client = get_redis_client()

        async with self._session_factory() as session:
            await publish_outbox_batch(session, redis_client, batch_size=self._batch_size)

        async with self._session_factory() as session:
            await expire_overdue_offers(session, redis_client, batch_size=self._batch_size)

        await promote_due_retries(redis_client, limit=self._batch_size)

        if include_reconcile:
            async with self._session_factory() as session:
                await reconcile_ready_orders(session, redis_client, batch_size=self._batch_size)

        order_id = await pop_dispatch_job(
            redis_client,
            timeout_seconds=max(1, int(self._poll_interval)),
        )
        if order_id is not None:
            async with self._session_factory() as session:
                await dispatch_order(session, redis_client, order_id)

    async def run(self) -> None:
        """Run the dispatch worker until gracefully stopped, cleaning up resources on exit."""
        logger.info("Tomato Live dispatch worker starting")
        last_reconcile = 0.0
        try:
            ready = await self.wait_for_dependencies()
            if not ready:
                return

            logger.info("Tomato Live dispatch worker ready")
            while not self._stop_event.is_set():
                now_mono = time.monotonic()
                do_reconcile = (now_mono - last_reconcile) >= self._reconcile_interval
                try:
                    await self.run_once(include_reconcile=do_reconcile)
                    if do_reconcile:
                        last_reconcile = now_mono
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error(
                        "Dispatch worker iteration failed; retrying after backoff",
                        extra={"error_type": type(exc).__name__},
                    )
                    try:
                        await asyncio.wait_for(
                            self._stop_event.wait(),
                            timeout=self._poll_interval,
                        )
                    except TimeoutError:
                        continue
        finally:
            try:
                await close_redis_client()
            except Exception as exc:
                logger.error(
                    "Failed to close Redis client during worker shutdown",
                    extra={"error_type": type(exc).__name__},
                )
            finally:
                try:
                    await engine.dispose()
                except Exception as exc:
                    logger.error(
                        "Failed to dispose database engine during worker shutdown",
                        extra={"error_type": type(exc).__name__},
                    )
            logger.info("Tomato Live dispatch worker stopped")
