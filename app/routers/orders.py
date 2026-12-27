import asyncio
import time
from collections.abc import AsyncIterable
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, status
from fastapi.sse import EventSourceResponse, ServerSentEvent
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db
from app.errors import AppError
from app.models import Order, UserRole
from app.schemas import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.security import AuthPrincipal, CurrentUserDep, decode_access_token, extract_bearer_token
from app.services.events import event_hub
from app.services.geo import estimate_eta_minutes
from app.services.locations import get_rider_live_location
from app.services.orders import (
    authorize_order_view,
    build_order_response,
    create_order_idempotent,
    transition_order_status,
)

router = APIRouter(prefix="/api/orders", tags=["orders"])
DbDep = Annotated[AsyncSession, Depends(get_db)]


def _resolve_track_user(
    authorization: str | None,
    token_query: str | None,
) -> AuthPrincipal:
    """Allow SSE auth via Authorization header OR ?token= for browser EventSource."""
    if authorization:
        return decode_access_token(extract_bearer_token(authorization))
    if token_query:
        return decode_access_token(token_query)
    raise AppError(
        code="MISSING_TOKEN",
        message="Authentication token required (Bearer header or token query param)",
        status_code=status.HTTP_401_UNAUTHORIZED,
    )


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    user: CurrentUserDep,
    db: DbDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> OrderResponse:
    if user.role not in (UserRole.CUSTOMER, UserRole.ADMIN):
        raise AppError(
            code="FORBIDDEN",
            message="Only customers or admins can place orders",
            status_code=status.HTTP_403_FORBIDDEN,
        )
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            code="MISSING_IDEMPOTENCY_KEY",
            message="Idempotency-Key header is required",
            status_code=status.HTTP_400_BAD_REQUEST,
        )

    order, _created = await create_order_idempotent(
        db=db,
        user=user,
        idempotency_key=idempotency_key.strip(),
        payload=payload,
    )
    return await build_order_response(order)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(order_id: str, user: CurrentUserDep, db: DbDep) -> OrderResponse:
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    authorize_order_view(order, user)
    return await build_order_response(order)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    order_id: str,
    payload: UpdateOrderStatusRequest,
    user: CurrentUserDep,
    db: DbDep,
) -> OrderResponse:
    order = await transition_order_status(
        db=db,
        order_id=order_id,
        target_status=payload.status,
        user=user,
        note=payload.note,
    )
    return await build_order_response(order)


@router.get("/{order_id}/track", response_class=EventSourceResponse)
async def track_order_sse(
    order_id: str,
    db: DbDep,
    authorization: Annotated[str | None, Header()] = None,
    token: Annotated[str | None, Query()] = None,
) -> AsyncIterable[ServerSentEvent]:
    """Stream live order status, rider coordinates, and ETA updates over SSE."""
    user = _resolve_track_user(authorization, token)

    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    authorize_order_view(order, user)

    live = await get_rider_live_location(order.rider_id) if order.rider_id else None
    eta = estimate_eta_minutes(
        order_status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=live["lat"] if live else None,
        rider_lng=live["lng"] if live else None,
        speed_kmph=live["speed_kmph"] if live else None,
    )

    initial_payload = {
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_id": order.rider_id,
        "lat": live["lat"] if live else None,
        "lng": live["lng"] if live else None,
        "eta_minutes": eta,
        "ts": time.time(),
    }

    # Subscribe BEFORE releasing snapshot so no concurrent event is missed.
    async with event_hub.subscribe(order_id) as queue:
        yield ServerSentEvent(data=initial_payload, event="snapshot")

        if order.status in ("DELIVERED", "CANCELLED"):
            return

        while True:
            try:
                msg = await asyncio.wait_for(queue.get(), timeout=15.0)
            except TimeoutError:
                yield ServerSentEvent(comment="keepalive")
                continue

            event_type = str(msg.get("event", "update"))
            event_data = msg.get("data", {})
            yield ServerSentEvent(data=event_data, event=event_type)

            if isinstance(event_data, dict) and event_data.get("status") in (
                "DELIVERED",
                "CANCELLED",
            ):
                return
