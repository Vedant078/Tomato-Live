"""Structured JSON logging and pure-ASGI request ID middleware."""

from __future__ import annotations

import json
import logging
import re
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping, MutableMapping
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import Any

REQUEST_ID_HEADER = b"x-request-id"
_REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_REDACTED = "[REDACTED]"

# Substrings matched case-insensitively against extra log field keys.
_SENSITIVE_KEY_MARKERS = (
    "authorization",
    "cookie",
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
    "x-signature",
    "x_signature",
    "x-api-key",
    "x_api_key",
    "credential",
    "private_key",
)

# Standard LogRecord attributes excluded when copying user-supplied `extra` fields.
_RESERVED_RECORD_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "message",
        "module",
        "msecs",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    }
)

# ContextVar isolates request_id per asyncio task/request without thread-local leaks.
request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

ASGIApp = Callable[
    [
        MutableMapping[str, Any],
        Callable[[], Awaitable[MutableMapping[str, Any]]],
        Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ],
    Awaitable[None],
]


def get_request_id() -> str | None:
    """Return the active request ID for the current async context, if any."""
    return request_id_var.get()


def set_request_id(request_id: str | None) -> Token[str | None]:
    """Set the active request ID and return a token for later reset."""
    return request_id_var.set(request_id)


def reset_request_id(token: Token[str | None]) -> None:
    """Restore the previous request ID context using the token from set_request_id()."""
    request_id_var.reset(token)


def resolve_request_id(raw_value: str | None) -> str:
    """Accept a safe incoming X-Request-ID value, otherwise generate a fresh UUID4."""
    if raw_value is not None:
        candidate = raw_value.strip()
        if _REQUEST_ID_PATTERN.fullmatch(candidate):
            return candidate
    return str(uuid.uuid4())


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(marker in lowered for marker in _SENSITIVE_KEY_MARKERS)


def _sanitize_value(value: Any) -> Any:
    """Recursively redact values under sensitive keys inside dicts/lists."""
    if isinstance(value, Mapping):
        return {
            str(k): (_REDACTED if _is_sensitive_key(str(k)) else _sanitize_value(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_value(item) for item in value]
    return value


class JsonFormatter(logging.Formatter):
    """Formats Python LogRecord instances as single-line structured JSON."""

    def __init__(self, *, service: str | None = None) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        if self._service:
            payload["service"] = self._service

        # Read request_id from explicit extra first, otherwise from the active ContextVar.
        explicit_request_id = getattr(record, "request_id", None)
        active_request_id = (
            explicit_request_id if explicit_request_id is not None else get_request_id()
        )
        if active_request_id is not None:
            payload["request_id"] = active_request_id

        for key, value in record.__dict__.items():
            if key in _RESERVED_RECORD_ATTRS or key == "request_id" or key.startswith("_"):
                continue
            payload[key] = _REDACTED if _is_sensitive_key(key) else _sanitize_value(value)

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        if record.stack_info:
            payload["stack_info"] = self.formatStack(record.stack_info)

        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logging(level: str = "INFO", *, service: str | None = None) -> None:
    """Configure root JSON logging for either the API server or background worker."""
    normalized_level = level.strip().upper()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service=service))

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(normalized_level)

    # Route Uvicorn loggers through the root JSON handler to avoid duplicate/plain-text lines.
    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uv_logger = logging.getLogger(logger_name)
        uv_logger.handlers.clear()
        uv_logger.propagate = True


class RequestIDMiddleware:
    """Pure ASGI middleware that binds a validated or generated X-Request-ID per request.

    Using pure ASGI (instead of BaseHTTPMiddleware) avoids buffering streaming responses
    such as Server-Sent Events (SSE) and keeps ContextVar scoping direct and leak-free.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        if scope.get("type") not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return

        raw_request_id = _extract_header(scope.get("headers", ()), REQUEST_ID_HEADER)
        request_id = resolve_request_id(raw_request_id)
        token = set_request_id(request_id)

        async def send_with_request_id(message: MutableMapping[str, Any]) -> None:
            if message.get("type") in {"http.response.start", "websocket.accept"}:
                headers = [
                    (k, v)
                    for k, v in (message.get("headers") or ())
                    if k.lower() != REQUEST_ID_HEADER
                ]
                headers.append((REQUEST_ID_HEADER, request_id.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        finally:
            reset_request_id(token)


def _extract_header(headers: Any, target: bytes) -> str | None:
    """Extract the first matching header value safely from an ASGI header sequence."""
    for key, value in headers:
        if isinstance(key, (bytes, bytearray)) and key.lower() == target:
            try:
                return value.decode("ascii")
            except (AttributeError, UnicodeDecodeError):
                return None
    return None
