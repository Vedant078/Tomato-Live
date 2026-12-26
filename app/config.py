"""Application configuration loaded from environment variables and `.env`."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_DEV_JWT_SECRET_DEFAULT = "dev-only-insecure-jwt-secret-change-me"
_DEV_WEBHOOK_SECRET_DEFAULT = "dev-only-insecure-webhook-secret-change-me"
_VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


class Settings(BaseSettings):
    """Typed runtime settings shared by the FastAPI API and async worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    app_env: Literal["development", "staging", "production", "test"] = "development"
    log_level: str = "INFO"

    # Infrastructure (repr=False prevents accidental credential exposure in repr/tracebacks)
    database_url: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/tomato_live",
        repr=False,
    )
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        repr=False,
    )

    # Security (SecretStr masks values automatically in repr/str/serialization)
    jwt_secret: SecretStr = Field(default_factory=lambda: SecretStr(_DEV_JWT_SECRET_DEFAULT))
    jwt_algorithm: str = "HS256"
    jwt_access_token_expire_minutes: int = Field(default=1440, gt=0)

    payment_webhook_secret: SecretStr = Field(
        default_factory=lambda: SecretStr(_DEV_WEBHOOK_SECRET_DEFAULT)
    )
    webhook_tolerance_seconds: int = Field(default=300, gt=0)

    # Evaluation hook (disabled by default; enable only on evaluation deployments)
    enable_eval_hooks: bool = False

    # Dispatch & rider presence
    dispatch_offer_timeout_seconds: int = Field(default=30, gt=0)
    rider_offline_threshold_seconds: int = Field(default=60, gt=0)
    run_embedded_worker: bool = False

    # Live SSE tracking (M7)
    tracking_heartbeat_seconds: float = Field(default=15.0, gt=0)
    tracking_reconcile_seconds: float = Field(default=5.0, gt=0)

    # AI Support (optional; deterministic tool-grounded fallback runs when unset)
    support_llm_provider: Literal["gemini", "openai"] | None = None
    gemini_api_key: SecretStr | None = None
    openai_api_key: SecretStr | None = None

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError("LOG_LEVEL must be a string")
        normalized = value.strip().upper()
        if normalized not in _VALID_LOG_LEVELS:
            allowed = ", ".join(sorted(_VALID_LOG_LEVELS))
            raise ValueError(f"LOG_LEVEL must be one of: {allowed}")
        return normalized

    @field_validator("gemini_api_key", "openai_api_key", mode="before")
    @classmethod
    def _empty_secret_to_none(cls, value: object) -> object:
        # `.env` entries like `GEMINI_API_KEY=` arrive as empty strings rather than None.
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("support_llm_provider", mode="before")
    @classmethod
    def _normalize_optional_provider(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip().lower()
            return stripped or None
        return value

    @model_validator(mode="after")
    def _reject_default_secrets_in_production(self) -> Settings:
        if self.app_env == "production":
            jwt_value = self.jwt_secret.get_secret_value().strip()
            if not jwt_value or jwt_value == _DEV_JWT_SECRET_DEFAULT:
                raise ValueError(
                    "JWT_SECRET must be explicitly set in production (not empty or default)"
                )
            webhook_value = self.payment_webhook_secret.get_secret_value().strip()
            if not webhook_value or webhook_value == _DEV_WEBHOOK_SECRET_DEFAULT:
                raise ValueError(
                    "PAYMENT_WEBHOOK_SECRET must be explicitly set in production "
                    "(not empty or default)"
                )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance (call cache_clear() in tests after env changes)."""
    return Settings()


settings = get_settings()
