from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models import OrderStatus, PaymentStatus, UserRole


class Coords(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


# --- Auth ---


class RegisterRequest(BaseModel):
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=6, max_length=128)
    name: str = Field(min_length=1, max_length=120)
    role: UserRole = UserRole.CUSTOMER
    # Optional role-specific fields
    rider_capacity: int | None = Field(default=None, ge=1, le=10)
    restaurant_name: str | None = Field(default=None, max_length=160)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)


class LoginRequest(BaseModel):
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=1, max_length=128)


class UserProfile(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    email: str
    name: str
    role: UserRole
    rider_id: str | None = None
    restaurant_id: str | None = None


class AuthResponse(BaseModel):
    token: str
    user: UserProfile


# --- Eval hooks (exact contract) ---


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: Coords = Field(default_factory=lambda: Coords(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]


# --- Orders ---


class OrderItemInput(BaseModel):
    name: str = Field(default="Item", min_length=1, max_length=120)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(default=0.0, ge=0.0)


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(min_length=1, max_length=64)
    items: list[OrderItemInput] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0.0)
    dropoff: Coords | None = None
    dropoff_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    dropoff_lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    notes: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def validate_total_or_items(self) -> "CreateOrderRequest":
        if self.total is None and not self.items:
            raise ValueError("Either 'items' or 'total' must be provided")
        return self


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus
    note: str | None = Field(default=None, max_length=255)


class OrderResponse(BaseModel):
    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: OrderStatus
    payment_status: PaymentStatus
    total: float
    items: list[dict[str, Any]]
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    notes: str | None = None
    eta_minutes: float | None = None
    delay_reason: str | None = None
    created_at: datetime
    updated_at: datetime
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None


# --- Riders & Dispatch ---


class RiderLocationRequest(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    speed_kmph: float | None = Field(default=None, ge=0.0, le=200.0)


class RiderLocationResponse(BaseModel):
    rider_id: str
    lat: float
    lng: float
    online: bool
    active_orders_notified: int


class OfferSummary(BaseModel):
    offer_id: str
    order_id: str
    distance_km: float | None = None
    expires_at: datetime | None = None


class RiderOffersResponse(BaseModel):
    offers: list[OfferSummary]


class AcceptOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
    active_orders: int
    capacity: int


# --- Payments ---


class PaymentWebhookData(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    amount: float = Field(ge=0.0)


class PaymentWebhookPayload(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    type: str = Field(min_length=1, max_length=64)
    data: PaymentWebhookData


class PaymentWebhookResponse(BaseModel):
    received: bool
    duplicate: bool = False
    order_id: str
    order_status: str
    payment_status: str


# --- AI Support & Ops ---


class SupportAskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    order_id: str | None = Field(default=None, max_length=64)


class ToolCallTrace(BaseModel):
    tool: str
    arguments: dict[str, Any]
    result: dict[str, Any]


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str | None = None
    grounded_status: str | None = None
    delay_reason: str | None = None
    model: str
    used_llm: bool
    tool_calls: list[ToolCallTrace]


class OpsDelaySummaryResponse(BaseModel):
    total_classified: int
    by_reason: dict[str, int]
    recent: list[dict[str, Any]]
