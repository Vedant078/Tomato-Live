"""Focused unit tests for password hashing, JWT handling, and auth dependencies."""

from __future__ import annotations

import unittest
from datetime import UTC, datetime, timedelta

import httpx
import jwt
from fastapi import Depends, FastAPI

from app.config import Settings, get_settings
from app.core.dependencies import get_current_user, require_roles
from app.core.error_handlers import register_exception_handlers
from app.core.exceptions import UnauthorizedError
from app.core.logging import RequestIDMiddleware
from app.core.security import (
    AuthenticatedUser,
    UserRole,
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)


def _make_settings(**overrides: object) -> Settings:
    defaults: dict[str, object] = {
        "jwt_secret": "test-only-signing-secret-value-12345",
        "jwt_algorithm": "HS256",
        "jwt_access_token_expire_minutes": 30,
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)  # type: ignore[arg-type]


class TestPasswordHashing(unittest.TestCase):
    def test_hash_differs_and_verifies_correctly(self) -> None:
        raw = "CorrectHorseBatteryStaple!99"
        hashed = hash_password(raw)
        self.assertNotEqual(hashed, raw)
        self.assertTrue(hashed.startswith("$argon2id$"))
        self.assertTrue(verify_password(raw, hashed))
        self.assertFalse(verify_password("WrongPassword!1", hashed))

    def test_invalid_hash_fails_safely(self) -> None:
        self.assertFalse(verify_password("secret", "not-a-valid-hash"))
        self.assertFalse(verify_password("secret", ""))
        self.assertFalse(verify_password("", "$argon2id$v=19$invalid"))
        # Well-formed prefix but malformed Argon2id body triggers HashVerificationError internally.
        self.assertFalse(verify_password("secret", "$argon2id$v=19$m=65536,t=3,p=4$bad$bad"))

    def test_empty_password_rejected_on_hash(self) -> None:
        with self.assertRaises(ValueError):
            hash_password("")


class TestJWT(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = _make_settings()

    def test_token_contains_required_claims_and_expiry(self) -> None:
        before = int(datetime.now(tz=UTC).timestamp())
        token = create_access_token("user-42", UserRole.RIDER, settings=self.settings)
        after = int(datetime.now(tz=UTC).timestamp())

        claims = jwt.decode(
            token,
            self.settings.jwt_secret.get_secret_value(),
            algorithms=[self.settings.jwt_algorithm],
        )
        self.assertEqual(claims["sub"], "user-42")
        self.assertEqual(claims["role"], "rider")
        self.assertTrue(before <= claims["iat"] <= after)
        expected_exp = claims["iat"] + (self.settings.jwt_access_token_expire_minutes * 60)
        self.assertEqual(claims["exp"], expected_exp)

    def test_valid_token_decodes_to_typed_identity(self) -> None:
        token = create_access_token("cust-1", UserRole.CUSTOMER, settings=self.settings)
        identity = decode_access_token(token, settings=self.settings)
        self.assertEqual(identity, AuthenticatedUser(user_id="cust-1", role=UserRole.CUSTOMER))

    def test_expired_token_rejected(self) -> None:
        now = int(datetime.now(tz=UTC).timestamp())
        token = jwt.encode(
            {"sub": "user-1", "role": UserRole.ADMIN.value, "iat": now - 60, "exp": now - 10},
            self.settings.jwt_secret.get_secret_value(),
            algorithm=self.settings.jwt_algorithm,
        )
        with self.assertRaises(UnauthorizedError) as ctx:
            decode_access_token(token, settings=self.settings)
        self.assertEqual(ctx.exception.error_code, "TOKEN_EXPIRED")
        self.assertNotIn(token, ctx.exception.message)

    def test_zero_and_negative_expiration_rejected(self) -> None:
        with self.assertRaises(ValueError):
            create_access_token(
                "user-1",
                UserRole.CUSTOMER,
                expires_delta=timedelta(seconds=0),
                settings=self.settings,
            )
        with self.assertRaises(ValueError):
            create_access_token(
                "user-1",
                UserRole.CUSTOMER,
                expires_delta=timedelta(seconds=-10),
                settings=self.settings,
            )

    def test_unsupported_algorithm_rejected(self) -> None:
        now = int(datetime.now(tz=UTC).timestamp())
        token = jwt.encode(
            {"sub": "user-1", "role": UserRole.RIDER.value, "iat": now, "exp": now + 60},
            self.settings.jwt_secret.get_secret_value(),
            algorithm="HS512",
        )
        with self.assertRaises(UnauthorizedError) as ctx:
            decode_access_token(token, settings=self.settings)
        self.assertEqual(ctx.exception.error_code, "INVALID_TOKEN")
        self.assertNotIn(token, ctx.exception.message)

    def test_invalid_signature_rejected(self) -> None:
        token = create_access_token("user-1", UserRole.RIDER, settings=self.settings)
        other_settings = _make_settings(jwt_secret="completely-different-secret-value")
        with self.assertRaises(UnauthorizedError) as ctx:
            decode_access_token(token, settings=other_settings)
        self.assertEqual(ctx.exception.error_code, "INVALID_TOKEN")
        self.assertNotIn(token, ctx.exception.message)

    def test_missing_or_invalid_claims_rejected(self) -> None:
        now = int(datetime.now(tz=UTC).timestamp())
        bad_payloads = [
            {"role": "rider", "iat": now, "exp": now + 60},  # missing sub
            {"sub": "   ", "role": "rider", "iat": now, "exp": now + 60},  # blank sub
            {"sub": 123, "role": "rider", "iat": now, "exp": now + 60},  # non-str sub
            {"sub": "u1", "iat": now, "exp": now + 60},  # missing role
            {"sub": "u1", "role": "superadmin", "iat": now, "exp": now + 60},  # invalid role
            {"sub": "u1", "role": 999, "iat": now, "exp": now + 60},  # non-str role
        ]
        for payload in bad_payloads:
            forged = jwt.encode(
                payload,
                self.settings.jwt_secret.get_secret_value(),
                algorithm=self.settings.jwt_algorithm,
            )
            with self.assertRaises(UnauthorizedError) as ctx:
                decode_access_token(forged, settings=self.settings)
            self.assertEqual(ctx.exception.error_code, "INVALID_TOKEN")
            self.assertNotIn(forged, ctx.exception.message)


class TestAuthDependencies(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = get_settings()
        app = FastAPI()
        register_exception_handlers(app)

        @app.get("/me")
        async def me(
            user: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
        ) -> dict[str, str]:
            return {"user_id": user.user_id, "role": user.role.value}

        @app.get("/ops")
        async def ops(
            user: AuthenticatedUser = Depends(  # noqa: B008
                require_roles(UserRole.ADMIN, UserRole.RESTAURANT)  # noqa: B008
            ),
        ) -> dict[str, str]:
            return {"user_id": user.user_id, "role": user.role.value}

        transport = httpx.ASGITransport(app=RequestIDMiddleware(app), raise_app_exceptions=False)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_missing_and_malformed_bearer_tokens_return_401(self) -> None:
        res_missing = await self.client.get("/me", headers={"X-Request-ID": "r-miss"})
        self.assertEqual(res_missing.status_code, 401)
        self.assertEqual(res_missing.json()["error"]["code"], "MISSING_TOKEN")
        self.assertEqual(res_missing.json()["error"]["request_id"], "r-miss")

        malformed_headers = [
            "Basic dXNlcjpwYXNz",
            "Bearer",
            "Bearer not-a-real-jwt-secret-token",
        ]
        for auth_header in malformed_headers:
            res = await self.client.get("/me", headers={"Authorization": auth_header})
            self.assertEqual(res.status_code, 401)
            self.assertEqual(res.json()["error"]["code"], "INVALID_TOKEN")
            self.assertNotIn("not-a-real-jwt-secret-token", res.text)
            self.assertNotIn("dXNlcjpwYXNz", res.text)

    async def test_disallowed_role_returns_403(self) -> None:
        rider_token = create_access_token("rider-7", UserRole.RIDER, settings=self.settings)
        res = await self.client.get("/ops", headers={"Authorization": f"Bearer {rider_token}"})
        self.assertEqual(res.status_code, 403)
        self.assertEqual(res.json()["error"]["code"], "INSUFFICIENT_ROLE")
        self.assertNotIn(rider_token, res.text)

    async def test_allowed_role_succeeds(self) -> None:
        rest_token = create_access_token("rest-3", UserRole.RESTAURANT, settings=self.settings)
        res = await self.client.get("/ops", headers={"Authorization": f"Bearer {rest_token}"})
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json(), {"user_id": "rest-3", "role": "restaurant"})

        admin_token = create_access_token("admin-1", UserRole.ADMIN, settings=self.settings)
        res_admin = await self.client.get(
            "/ops", headers={"Authorization": f"Bearer {admin_token}"}
        )
        self.assertEqual(res_admin.status_code, 200)
        self.assertEqual(res_admin.json(), {"user_id": "admin-1", "role": "admin"})

    def test_require_roles_rejects_empty_and_invalid_roles(self) -> None:
        with self.assertRaises(ValueError):
            require_roles()
        with self.assertRaises(ValueError):
            require_roles("superadmin")


if __name__ == "__main__":
    unittest.main()
