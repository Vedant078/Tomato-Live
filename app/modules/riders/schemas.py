"""Pydantic schemas for rider location updates and responses."""

from __future__ import annotations

import math

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.redis_client.geo import validate_coordinates


class RiderLocationUpdateRequest(BaseModel):
    """Strict input contract for POST /api/riders/{rider_id}/location (PRD §4.3)."""

    model_config = ConfigDict(extra="forbid")

    lat: float
    lng: float
    heading: float | None = Field(default=None, ge=0.0, lt=360.0, allow_inf_nan=False)
    speed_mps: float | None = Field(default=None, ge=0.0, le=100.0, allow_inf_nan=False)

    @field_validator("lat", "lng", "heading", "speed_mps", mode="before")
    @classmethod
    def _reject_boolean(cls, value: object) -> object:
        # Reject bools before Pydantic coerces True/False to 1.0/0.0.
        if isinstance(value, bool):
            raise ValueError("Numeric telemetry values must not be boolean")
        if isinstance(value, (int, float)) and not math.isfinite(float(value)):
            raise ValueError("Numeric telemetry values must be finite")
        return value

    @model_validator(mode="after")
    def _validate_geo_coordinates(self) -> RiderLocationUpdateRequest:
        lat_val, lng_val = validate_coordinates(self.lat, self.lng)
        self.lat = lat_val
        self.lng = lng_val
        return self


class RiderLocationResponse(BaseModel):
    """Response returned after a rider location heartbeat update."""

    rider_id: str
    lat: float
    lng: float
    heading: float | None = None
    speed_mps: float | None = None
    is_online: bool
    last_seen_at: str
    offline_threshold_seconds: int
