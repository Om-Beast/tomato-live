"""Request bodies. Validation errors become the standard VALIDATION_ERROR envelope (400)."""
from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, EmailStr, Field, model_validator


class Location(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    lat: float = Field(ge=-85, le=85, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "long", "longitude"))


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    name: str = Field(min_length=1, max_length=120, validation_alias=AliasChoices("name", "item", "item_id", "id"))
    quantity: int = Field(default=1, ge=1, le=50, validation_alias=AliasChoices("quantity", "qty"))
    price: float = Field(default=0, ge=0, le=100000)


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    restaurant_id: str = Field(min_length=1, max_length=64, validation_alias=AliasChoices("restaurant_id", "restaurantId"))
    items: list[OrderItem] = Field(default_factory=list, max_length=50)
    delivery_location: Location | None = Field(
        default=None,
        validation_alias=AliasChoices("delivery_location", "deliveryLocation", "delivery", "dropoff",
                                      "drop", "drop_location", "customer_location", "address", "location"))
    notes: str | None = Field(default=None, max_length=500)

    @model_validator(mode="before")
    @classmethod
    def _flat_coordinates(cls, data):
        # Also accept {"lat": .., "lng": ..} at the top level.
        if isinstance(data, dict) and "lat" in data and ("lng" in data or "lon" in data) \
                and not any(k in data for k in ("delivery_location", "delivery", "dropoff", "location")):
            data = {**data, "delivery_location": {"lat": data["lat"], "lng": data.get("lng", data.get("lon"))}}
        return data


class StatusChangeRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
    reason: str | None = Field(default=None, max_length=255)

    @model_validator(mode="before")
    @classmethod
    def _normalise(cls, data):
        if isinstance(data, dict) and isinstance(data.get("status"), str):
            data = {**data, "status": data["status"].strip().upper().replace(" ", "_").replace("-", "_")}
            if data["status"] == "CANCELED":
                data["status"] = "CANCELLED"
        return data


class LocationPing(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    lat: float = Field(ge=-85, le=85, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "long", "longitude"))
    ts: float | None = Field(default=None, validation_alias=AliasChoices("ts", "timestamp", "recorded_at"),
                             description="Client fix time, unix seconds or ms. Out-of-order pings are ignored.")


class RegisterRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    name: str = Field(min_length=1, max_length=120)
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    role: Literal["customer", "restaurant", "rider"]
    location: Location | None = Field(default=None, description="Restaurant address (required) / customer home")
    capacity: int = Field(default=2, ge=1, le=4, description="Rider carrying capacity")
    avg_prep_seconds: int = Field(default=600, ge=60, le=7200)

    @model_validator(mode="after")
    def _restaurant_needs_location(self):
        if self.role == "restaurant" and self.location is None:
            raise ValueError("location is required for restaurants")
        return self


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=1, max_length=128)


class TestActorsRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    riders: int = Field(default=0, ge=0, le=2000)
    restaurants: int = Field(default=0, ge=0, le=500)
    customers: int = Field(default=0, ge=0, le=2000)
    admins: int = Field(default=0, ge=0, le=5)
    near: Location = Field(default_factory=lambda: Location(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=4)
    spread_km: float = Field(default=3.0, gt=0, le=20)


class SupportAskRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)
    question: str = Field(min_length=1, max_length=1000, validation_alias=AliasChoices("question", "message", "query", "q"))
    order_id: str | None = Field(default=None, max_length=64, validation_alias=AliasChoices("order_id", "orderId"))
