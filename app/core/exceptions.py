"""Application exception hierarchy for consistent API error responses."""

from __future__ import annotations

from typing import Any


class AppException(Exception):
    """Base exception mapped to the unified JSON error response format."""

    default_status_code: int = 500
    default_error_code: str = "INTERNAL_SERVER_ERROR"
    default_message: str = "An unexpected error occurred"

    def __init__(
        self,
        message: str | None = None,
        error_code: str | None = None,
        status_code: int | None = None,
        details: Any = None,
    ) -> None:
        self.message = message if message is not None else self.default_message
        self.error_code = (error_code or self.default_error_code).upper()
        self.status_code = status_code if status_code is not None else self.default_status_code
        self.details = details
        super().__init__(self.message)


class NotFoundError(AppException):
    """Raised when a requested resource does not exist (HTTP 404)."""

    default_status_code = 404
    default_error_code = "NOT_FOUND"
    default_message = "Resource not found"


class ConflictError(AppException):
    """Raised when a request conflicts with current resource state (HTTP 409)."""

    default_status_code = 409
    default_error_code = "CONFLICT"
    default_message = "Request conflicts with current state"


class ValidationError(AppException):
    """Raised when request data fails semantic validation (HTTP 422)."""

    default_status_code = 422
    default_error_code = "VALIDATION_ERROR"
    default_message = "Validation failed"


class UnauthorizedError(AppException):
    """Raised when authentication is missing or invalid (HTTP 401)."""

    default_status_code = 401
    default_error_code = "UNAUTHORIZED"
    default_message = "Authentication required"


class ForbiddenError(AppException):
    """Raised when an authenticated actor lacks permission (HTTP 403)."""

    default_status_code = 403
    default_error_code = "FORBIDDEN"
    default_message = "You do not have permission to perform this action"
