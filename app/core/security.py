"""Password hashing (Argon2id), JWT creation/verification, and RBAC identity types."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

import jwt
from pwdlib import PasswordHash
from pwdlib.exceptions import HashVerificationError, UnknownHashError

from app.config import Settings, get_settings
from app.core.exceptions import UnauthorizedError

_password_hash = PasswordHash.recommended()


class UserRole(StrEnum):
    """Allowed RBAC roles for Tomato Live actors."""

    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


@dataclass(frozen=True, slots=True)
class AuthenticatedUser:
    """Immutable authenticated identity extracted from a verified access token."""

    user_id: str
    role: UserRole


def hash_password(password: str) -> str:
    """Hash a plaintext password using Argon2id."""
    if not password:
        raise ValueError("Password must not be empty")
    return _password_hash.hash(password)


def verify_password(plain_password: str, hashed_password: str) -> bool:
    """Verify a plaintext password against a stored hash without leaking crypto errors."""
    if not plain_password or not hashed_password:
        return False
    try:
        return _password_hash.verify(plain_password, hashed_password)
    except (UnknownHashError, HashVerificationError, ValueError, TypeError):
        return False


def create_access_token(
    subject: str,
    role: UserRole | str,
    *,
    expires_delta: timedelta | None = None,
    settings: Settings | None = None,
) -> str:
    """Create a signed JWT access token with standard sub, role, iat, and exp claims."""
    if not isinstance(subject, str) or not subject.strip():
        raise ValueError("Token subject must be a non-empty string")
    validated_role = UserRole(role)

    if expires_delta is not None and expires_delta <= timedelta(0):
        raise ValueError("Token expiration delta must be positive")

    cfg = settings or get_settings()
    now = datetime.now(tz=UTC)
    lifetime = (
        expires_delta
        if expires_delta is not None
        else timedelta(minutes=cfg.jwt_access_token_expire_minutes)
    )
    payload = {
        "sub": subject.strip(),
        "role": validated_role.value,
        "iat": int(now.timestamp()),
        "exp": int((now + lifetime).timestamp()),
    }
    return jwt.encode(
        payload,
        cfg.jwt_secret.get_secret_value(),
        algorithm=cfg.jwt_algorithm,
    )


def decode_access_token(
    token: str,
    *,
    settings: Settings | None = None,
) -> AuthenticatedUser:
    """Decode and strictly validate a JWT access token into an AuthenticatedUser."""
    if not isinstance(token, str) or not token.strip():
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    cfg = settings or get_settings()
    try:
        payload = jwt.decode(
            token,
            cfg.jwt_secret.get_secret_value(),
            algorithms=[cfg.jwt_algorithm],
            options={"require": ["sub", "role", "iat", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise UnauthorizedError("Access token has expired", error_code="TOKEN_EXPIRED") from exc
    except jwt.InvalidTokenError as exc:
        raise UnauthorizedError(
            "Invalid authentication token", error_code="INVALID_TOKEN"
        ) from exc

    raw_sub = payload.get("sub")
    if not isinstance(raw_sub, str) or not raw_sub.strip():
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")

    raw_role = payload.get("role")
    if not isinstance(raw_role, str):
        raise UnauthorizedError("Invalid authentication token", error_code="INVALID_TOKEN")
    try:
        validated_role = UserRole(raw_role)
    except ValueError as exc:
        raise UnauthorizedError(
            "Invalid authentication token", error_code="INVALID_TOKEN"
        ) from exc

    return AuthenticatedUser(user_id=raw_sub.strip(), role=validated_role)
