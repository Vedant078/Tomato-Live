"""Centralized FastAPI exception handlers returning one unified error schema."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.exceptions import AppException
from app.core.logging import get_request_id

logger = logging.getLogger(__name__)

_HTTP_STATUS_CODES: dict[int, str] = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    422: "VALIDATION_ERROR",
    429: "TOO_MANY_REQUESTS",
    500: "INTERNAL_SERVER_ERROR",
    503: "SERVICE_UNAVAILABLE",
}


def _build_error_response(
    status_code: int,
    code: str,
    message: str,
    details: Any = None,
    *,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    """Build the single standard JSON error payload used across all API errors."""
    request_id = get_request_id()
    return JSONResponse(
        status_code=status_code,
        headers=dict(headers) if headers else None,
        content={
            "error": {
                "code": code.upper(),
                "message": message,
                "details": details,
                "request_id": request_id,
            }
        },
    )


def _extract_validation_details(exc: RequestValidationError) -> list[dict[str, str]]:
    """Return safe field-level validation metadata without echoing raw input values."""
    issues: list[dict[str, str]] = []
    for err in exc.errors():
        loc = err.get("loc", ())
        field = ".".join(str(part) for part in loc)
        issues.append(
            {
                "field": field,
                "message": str(err.get("msg", "Invalid value")),
                "type": str(err.get("type", "value_error")),
            }
        )
    return issues


async def handle_app_exception(_request: Request, exc: AppException) -> JSONResponse:
    """Handle known application exceptions raised by routes or services."""
    return _build_error_response(
        status_code=exc.status_code,
        code=exc.error_code,
        message=exc.message,
        details=exc.details,
    )


async def handle_validation_exception(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    """Handle FastAPI/Pydantic request validation errors safely."""
    return _build_error_response(
        status_code=422,
        code="VALIDATION_ERROR",
        message="Request validation failed",
        details=_extract_validation_details(exc),
    )


async def handle_unexpected_exception(_request: Request, _exc: Exception) -> JSONResponse:
    """Log unexpected exceptions internally and return a safe generic HTTP 500 response."""
    request_id = get_request_id()
    logger.exception("Unhandled server exception", extra={"request_id": request_id})
    return _build_error_response(
        status_code=500,
        code="INTERNAL_SERVER_ERROR",
        message="An unexpected error occurred",
        details=None,
    )


async def handle_http_exception(
    _request: Request, exc: StarletteHTTPException
) -> JSONResponse:
    """Format framework-generated HTTP errors (404/405/etc.) in the unified error schema."""
    code = _HTTP_STATUS_CODES.get(exc.status_code, "HTTP_ERROR")
    message = exc.detail if isinstance(exc.detail, str) else "Request failed"
    return _build_error_response(
        status_code=exc.status_code,
        code=code,
        message=message,
        details=None,
        headers=exc.headers,
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Register unified exception handlers on the given FastAPI application."""
    app.add_exception_handler(AppException, handle_app_exception)
    app.add_exception_handler(StarletteHTTPException, handle_http_exception)
    app.add_exception_handler(RequestValidationError, handle_validation_exception)
    app.add_exception_handler(Exception, handle_unexpected_exception)
