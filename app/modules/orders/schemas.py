"""Pydantic schemas and strict Decimal monetary helpers for orders."""

from __future__ import annotations

import uuid
from decimal import Decimal, InvalidOperation

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.db.models import OrderStatus
from app.redis_client.geo import validate_coordinates

MONEY_QUANT = Decimal("0.01")
# PostgreSQL NUMERIC(10, 2) stores values strictly below 10^8.
MAX_MONEY_VALUE = Decimal("100000000.00")


def format_decimal(value: Decimal) -> str:
    """Format a Decimal as an exact fixed 2-decimal string without float conversion."""
    return f"{value.quantize(MONEY_QUANT):f}"


def parse_money_decimal(value: object) -> Decimal:
    """Validate a monetary value as a positive finite Decimal with at most 2 decimal places."""
    if isinstance(value, bool):
        raise ValueError("Monetary value must be a decimal number or string, not boolean")
    if isinstance(value, float):
        raise ValueError("Monetary value must not be passed as a binary float")
    if isinstance(value, (int, Decimal)):
        dec = Decimal(value)
    elif isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ValueError("Monetary value must not be empty")
        try:
            dec = Decimal(stripped)
        except InvalidOperation as exc:
            raise ValueError("Invalid decimal monetary value") from exc
    else:
        raise ValueError("Monetary value must be a decimal string, integer, or Decimal")

    if not dec.is_finite():
        raise ValueError("Monetary value must be finite")
    if dec <= Decimal("0"):
        raise ValueError("Monetary value must be positive")
    # Check range BEFORE quantize() so huge exponents (e.g. 1e30) cannot trigger InvalidOperation.
    if dec >= MAX_MONEY_VALUE:
        raise ValueError("Monetary value exceeds maximum supported amount")
    if dec != dec.quantize(MONEY_QUANT):
        raise ValueError("Monetary value must have at most 2 decimal places")
    return dec.quantize(MONEY_QUANT)


class LocationPayload(BaseModel):
    """Geographic coordinates validated against Redis GEO bounds."""

    model_config = ConfigDict(extra="forbid")

    lat: float
    lng: float

    @field_validator("lat", "lng", mode="before")
    @classmethod
    def _reject_boolean(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Coordinate must be a number, not a boolean")
        return value

    @model_validator(mode="after")
    def _validate_bounds(self) -> LocationPayload:
        lat_val, lng_val = validate_coordinates(self.lat, self.lng)
        self.lat = lat_val
        self.lng = lng_val
        return self


class OrderItemInput(BaseModel):
    """Single item supplied when creating an order."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=255)
    price: Decimal
    quantity: int = Field(gt=0, le=1000)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                raise ValueError("Item name must not be empty")
            return stripped
        return value

    @field_validator("price", mode="before")
    @classmethod
    def _validate_price(cls, value: object) -> Decimal:
        return parse_money_decimal(value)

    @field_validator("quantity", mode="before")
    @classmethod
    def _reject_boolean_quantity(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("Item quantity must be a positive integer, not boolean")
        return value


class CreateOrderRequest(BaseModel):
    """Strict input contract for POST /api/orders (forbids lifecycle fields)."""

    model_config = ConfigDict(extra="forbid")

    restaurant_id: uuid.UUID
    items: list[OrderItemInput] | None = Field(default=None, min_length=1)
    total: Decimal | None = None
    delivery_location: LocationPayload | None = None

    @field_validator("total", mode="before")
    @classmethod
    def _validate_total(cls, value: object) -> Decimal | None:
        if value is None:
            return None
        return parse_money_decimal(value)

    @model_validator(mode="after")
    def _validate_amount_presence(self) -> CreateOrderRequest:
        if self.items is None and self.total is None:
            raise ValueError("Either items or total must be provided")
        return self


class OrderItemSnapshot(BaseModel):
    """Immutable item price snapshot stored in orders.items JSONB."""

    name: str
    unit_price: str
    quantity: int
    line_total: str


class OrderResponse(BaseModel):
    """Public order representation (monetary totals serialized as exact decimal strings)."""

    id: str
    status: str
    payment_status: str
    total: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    items: list[OrderItemSnapshot]
    pickup_location: LocationPayload
    delivery_location: LocationPayload
    eta_seconds: int | None = None
    created_at: str


class OrderDetailResponse(OrderResponse):
    """Extended order representation returned by GET /api/orders/{id} and status transitions."""

    delay_reason: str | None = None
    cancel_reason: str | None = None
    paid_at: str | None = None
    accepted_at: str | None = None
    ready_at: str | None = None
    picked_up_at: str | None = None
    delivered_at: str | None = None
    cancelled_at: str | None = None
    updated_at: str | None = None


class UpdateOrderStatusRequest(BaseModel):
    """Strict input contract for POST /api/orders/{order_id}/status."""

    model_config = ConfigDict(extra="forbid")

    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _normalize_reason(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        return value
