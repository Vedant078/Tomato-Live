"""FastAPI dependencies for authentication and role-based authorization."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.exceptions import ForbiddenError, UnauthorizedError
from app.core.security import AuthenticatedUser, UserRole, decode_access_token

# auto_error=False lets us raise UnauthorizedError (401) in the unified JSON format.
bearer_scheme = HTTPBearer(auto_error=False)


async def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),  # noqa: B008
) -> AuthenticatedUser:
    """Extract and verify the Bearer JWT from the Authorization header."""
    raw_auth_header = request.headers.get("authorization")
    if raw_auth_header is None:
        raise UnauthorizedError("Authentication token is missing", error_code="MISSING_TOKEN")

    if (
        credentials is None
        or credentials.scheme.lower() != "bearer"
        or not credentials.credentials.strip()
    ):
        raise UnauthorizedError("Invalid authorization header", error_code="INVALID_TOKEN")

    return decode_access_token(credentials.credentials)


def require_roles(
    *allowed_roles: UserRole | str,
) -> Callable[[AuthenticatedUser], Awaitable[AuthenticatedUser]]:
    """Create a FastAPI dependency enforcing that the caller holds an allowed role."""
    if not allowed_roles:
        raise ValueError("At least one allowed role must be provided")

    allowed = frozenset(UserRole(role) for role in allowed_roles)

    async def _check_role(
        current_user: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    ) -> AuthenticatedUser:
        if current_user.role not in allowed:
            raise ForbiddenError(
                "You do not have permission to perform this action",
                error_code="INSUFFICIENT_ROLE",
            )
        return current_user

    return _check_role
