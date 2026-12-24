"""Centralized FastAPI exception handlers returning one unified error schema."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.core.exceptions import AppException
from app.core.logging import get_request_id

logger = logging.getLogger(__name__)


def _build_error_response(
    status_code: int,
    code: str,
    message: str,
    details: Any = None,
) -> JSONResponse:
    """Build the single standard JSON error payload used across all API errors."""
    request_id = get_request_id()
    return JSONResponse(
        status_code=status_code,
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


def register_exception_handlers(app: FastAPI) -> None:
    """Register unified exception handlers on the given FastAPI application."""
    app.add_exception_handler(AppException, handle_app_exception)
    app.add_exception_handler(RequestValidationError, handle_validation_exception)
    app.add_exception_handler(Exception, handle_unexpected_exception)
