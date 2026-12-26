"""FastAPI application factory and outer ASGI app entrypoint."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import get_settings
from app.core.error_handlers import register_exception_handlers
from app.core.logging import ASGIApp, RequestIDMiddleware, configure_logging
from app.db.session import engine
from app.modules.eval.router import router as eval_router
from app.modules.health.router import router as health_router
from app.modules.orders.router import router as orders_router
from app.modules.payments.router import router as payments_router
from app.modules.riders.router import router as riders_router
from app.modules.support.router import router as support_router
from app.redis_client.client import close_redis_client

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    """Configure runtime logging and cleanly release shared resources on shutdown."""
    settings = get_settings()
    configure_logging(settings.log_level, service="api")
    logger.info("Tomato Live API starting", extra={"app_env": settings.app_env})
    try:
        yield
    finally:
        try:
            await close_redis_client()
        except Exception as exc:
            logger.error(
                "Failed to close Redis client during shutdown",
                extra={"dependency": "redis", "error_type": type(exc).__name__},
            )
        finally:
            try:
                await engine.dispose()
            except Exception as exc:
                logger.error(
                    "Failed to dispose database engine during shutdown",
                    extra={"dependency": "postgres", "error_type": type(exc).__name__},
                )
        logger.info("Tomato Live API stopped")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application (without outer ASGI wrapping)."""
    fastapi_app = FastAPI(
        title="Tomato Live API",
        version="0.1.0",
        description="Order dispatch and live tracking backend for Tomato Live.",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )
    register_exception_handlers(fastapi_app)
    fastapi_app.include_router(health_router)
    fastapi_app.include_router(eval_router)
    fastapi_app.include_router(orders_router)
    fastapi_app.include_router(payments_router)
    fastapi_app.include_router(riders_router)
    fastapi_app.include_router(support_router)
    return fastapi_app


# Wrap the completed FastAPI app so RequestIDMiddleware sits OUTSIDE Starlette's
# ServerErrorMiddleware, keeping request_id active even during unexpected 500 errors.
app: ASGIApp = RequestIDMiddleware(create_app())
