"""Pydantic request and response schemas matching the PRD evaluation actor contract."""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator, model_validator

from app.redis_client.geo import validate_coordinates


class Coordinates(BaseModel):
    """Geographic coordinates validated against Redis GEO bounds."""

    lat: float
    lng: float

    @field_validator("lat", "lng", mode="before")
    @classmethod
    def _reject_boolean(cls, value: object) -> object:
        # Reject bools before Pydantic coerces True/False to 1.0/0.0.
        if isinstance(value, bool):
            raise ValueError("Coordinate must be a number, not a boolean")
        return value

    @model_validator(mode="after")
    def _validate_geo_bounds(self) -> Coordinates:
        lat_val, lng_val = validate_coordinates(self.lat, self.lng)
        self.lat = lat_val
        self.lng = lng_val
        return self


class EvalActorsRequest(BaseModel):
    """Exact request contract for POST /api/eval/actors."""

    riders: int = Field(ge=0, le=500)
    restaurants: int = Field(ge=0, le=200)
    customers: int = Field(ge=0, le=500)
    near: Coordinates
    rider_capacity: int = Field(default=2, gt=0, le=20)


class EvalRiderResponse(BaseModel):
    """Seeded rider entry returned to the evaluator."""

    id: str
    token: str
    capacity: int


class EvalRestaurantResponse(BaseModel):
    """Seeded restaurant entry returned to the evaluator."""

    id: str
    token: str


class EvalCustomerResponse(BaseModel):
    """Seeded customer entry returned to the evaluator."""

    id: str
    token: str


class EvalActorsResponse(BaseModel):
    """Exact response contract for POST /api/eval/actors."""

    riders: list[EvalRiderResponse]
    restaurants: list[EvalRestaurantResponse]
    customers: list[EvalCustomerResponse]
