"""Order API routes (M1: idempotent order creation)."""

from __future__ import annotations

import json
import uuid
from decimal import Decimal

from fastapi import APIRouter, Depends, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import get_current_user, require_roles
from app.core.exceptions import AppException, ValidationError
from app.core.security import AuthenticatedUser, UserRole
from app.db.session import AsyncSessionLocal, get_db_session
from app.modules.orders.schemas import (
    CreateOrderRequest,
    OrderDetailResponse,
    OrderResponse,
    UpdateOrderStatusRequest,
)
from app.modules.orders.service import (
    _parse_actor_uuid,
    create_order,
    get_order_by_id,
    transition_order_status,
)
from app.modules.orders.tracking import (
    build_tracking_snapshot,
    stream_order_tracking,
    try_resolve_redis_client,
)
from app.redis_client.client import get_redis_client

router = APIRouter(prefix="/api/orders", tags=["orders"])

_MAX_IDEMPOTENCY_KEY_LENGTH = 255


def _validate_idempotency_key(raw_key: str | None) -> str:
    if raw_key is None or not raw_key.strip():
        raise AppException(
            "Idempotency-Key header is required",
            error_code="MISSING_IDEMPOTENCY_KEY",
            status_code=400,
        )
    key = raw_key.strip()
    if len(key) > _MAX_IDEMPOTENCY_KEY_LENGTH:
        raise ValidationError(
            f"Idempotency-Key must be at most {_MAX_IDEMPOTENCY_KEY_LENGTH} characters",
            error_code="INVALID_IDEMPOTENCY_KEY",
        )
    return key


def _reject_json_constant(constant: str) -> None:
    raise ValueError(f"Invalid JSON constant: {constant}")


async def _parse_create_order_request(request: Request) -> CreateOrderRequest:
    """Parse raw JSON with parse_float=Decimal so money never passes through binary float."""
    raw_body = await request.body()
    if not raw_body:
        raise AppException(
            "Request body must be valid JSON",
            error_code="INVALID_JSON",
            status_code=400,
        )
    try:
        parsed = json.loads(
            raw_body,
            parse_float=Decimal,
            parse_constant=_reject_json_constant,
        )
    except (ValueError, UnicodeDecodeError) as exc:
        raise AppException(
            "Request body must be valid JSON",
            error_code="INVALID_JSON",
            status_code=400,
        ) from exc

    if not isinstance(parsed, dict):
        raise ValidationError(
            "Request body must be a JSON object",
            error_code="VALIDATION_ERROR",
        )

    try:
        return CreateOrderRequest.model_validate(parsed)
    except PydanticValidationError as exc:
        # Prefix error locations with "body" to match standard FastAPI validation format.
        errors = [
            {**err, "loc": ("body", *err.get("loc", ()))}
            for err in exc.errors()
        ]
        raise RequestValidationError(errors) from exc


@router.post(
    "",
    status_code=201,
    response_model=OrderResponse,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {"schema": CreateOrderRequest.model_json_schema()}
            },
        }
    },
)
async def post_order(
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    customer: AuthenticatedUser = Depends(require_roles(UserRole.CUSTOMER)),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> JSONResponse:
    """Create a new order idempotently for the authenticated customer."""
    key = _validate_idempotency_key(idempotency_key)
    payload = await _parse_create_order_request(request)
    status_code, response_body = await create_order(
        session=session,
        customer=customer,
        payload=payload,
        idempotency_key=key,
    )
    return JSONResponse(status_code=status_code, content=response_body)


@router.get("/{order_id}", response_model=OrderDetailResponse)
async def get_order(
    order_id: uuid.UUID,
    actor: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> OrderDetailResponse:
    """Retrieve a single order if the caller is authorized to view it."""
    data = await get_order_by_id(session=session, actor=actor, order_id=order_id)
    return OrderDetailResponse.model_validate(data)


@router.post("/{order_id}/status", response_model=OrderDetailResponse)
async def post_order_status(
    order_id: uuid.UUID,
    payload: UpdateOrderStatusRequest,
    request: Request,
    actor: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> OrderDetailResponse:
    """Transition an order's lifecycle status atomically under role and payment checks."""
    redis_client = try_resolve_redis_client(request, get_redis_client)
    data = await transition_order_status(
        session=session,
        actor=actor,
        order_id=order_id,
        payload=payload,
        redis_client=redis_client,
    )
    return OrderDetailResponse.model_validate(data)


@router.get("/{order_id}/track")
async def get_order_tracking(
    order_id: uuid.UUID,
    request: Request,
    actor: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
) -> StreamingResponse:
    """Stream live order status and assigned rider location via Server-Sent Events (SSE).

    Uses Authorization: Bearer JWT header only (no query-string token support to avoid
    exposing JWTs in URLs/logs). Native browser EventSource cannot send custom headers;
    use fetch() with ReadableStream or another header-capable HTTP client.
    """
    actor_id = _parse_actor_uuid(actor)
    session_factory = request.app.dependency_overrides.get(get_db_session)
    # Build a short-lived session provider honoring test dependency overrides without
    # holding a DB session open across the lifetime of the SSE stream.
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _short_lived_session():
        if session_factory is None:
            async with AsyncSessionLocal() as db:
                yield db
        else:
            gen = session_factory()
            db = await gen.__anext__()
            failed = False
            try:
                yield db
            except BaseException as exc:
                failed = True
                try:
                    await gen.athrow(exc)
                except StopAsyncIteration:
                    pass
                raise
            finally:
                if not failed:
                    try:
                        await gen.__anext__()
                    except StopAsyncIteration:
                        pass

    # Pre-validate actor, order existence, and authorization BEFORE starting SSE streaming.
    async with _short_lived_session() as db:
        await build_tracking_snapshot(
            db,
            order_id,
            actor=actor,
            actor_id=actor_id,
            verify_actor_role=True,
        )

    event_stream = stream_order_tracking(
        order_id=order_id,
        actor=actor,
        actor_id=actor_id,
        session_factory=_short_lived_session,  # type: ignore[arg-type]
        redis_client_provider=lambda: try_resolve_redis_client(request, get_redis_client),
        request=request,
    )
    return StreamingResponse(
        event_stream,
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
