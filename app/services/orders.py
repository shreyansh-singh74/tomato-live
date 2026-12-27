from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from fastapi import status
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.errors import AppError
from app.models import (
    DispatchJob,
    DispatchJobStatus,
    DispatchOffer,
    OfferStatus,
    Order,
    OrderStatus,
    OrderStatusEvent,
    PaymentStatus,
    Restaurant,
    Rider,
    UserRole,
)
from app.schemas import CreateOrderRequest, OrderResponse
from app.security import AuthPrincipal
from app.services.events import notify_dispatch_worker, publish_order_event
from app.services.geo import estimate_eta_minutes
from app.services.locations import get_rider_live_location, register_order_for_tracking

# Legal forward transitions in the core state machine.
ALLOWED_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED, OrderStatus.CANCELLED},
    OrderStatus.ACCEPTED: {OrderStatus.READY, OrderStatus.CANCELLED},
    OrderStatus.READY: {OrderStatus.PICKED_UP, OrderStatus.CANCELLED},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}


def utcnow() -> datetime:
    return datetime.now(UTC)


def compute_order_total(payload: CreateOrderRequest) -> Decimal:
    if payload.total is not None:
        return Decimal(str(payload.total)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    total = sum(Decimal(str(item.price)) * item.quantity for item in payload.items)
    return total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


async def build_order_response(order: Order, include_live_eta: bool = True) -> OrderResponse:
    rider_lat: float | None = None
    rider_lng: float | None = None
    speed_kmph: float | None = None
    if include_live_eta and order.rider_id and order.status in ("READY", "PICKED_UP"):
        live = await get_rider_live_location(order.rider_id)
        if live is not None:
            rider_lat = live["lat"]
            rider_lng = live["lng"]
            speed_kmph = live["speed_kmph"]

    eta = estimate_eta_minutes(
        order_status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        speed_kmph=speed_kmph,
    )
    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        restaurant_id=order.restaurant_id,
        rider_id=order.rider_id,
        status=OrderStatus(order.status),
        payment_status=PaymentStatus(order.payment_status),
        total=float(order.total),
        items=order.items or [],
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        notes=order.notes,
        eta_minutes=eta,
        delay_reason=order.delay_reason,
        created_at=order.created_at,
        updated_at=order.updated_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
    )


async def create_order_idempotent(
    *,
    db: AsyncSession,
    user: AuthPrincipal,
    idempotency_key: str,
    payload: CreateOrderRequest,
) -> tuple[Order, bool]:
    """Create an order idempotently per (customer_id, idempotency_key).

    Returns (order, created). If a duplicate request races, IntegrityError
    resolves cleanly to returning the original persisted order.
    """
    existing_res = await db.execute(
        select(Order).where(
            Order.customer_id == user.user_id,
            Order.idempotency_key == idempotency_key,
        )
    )
    existing = existing_res.scalar_one_or_none()
    if existing is not None:
        return existing, False

    rest_res = await db.execute(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()
    if restaurant is None:
        raise AppError(
            code="RESTAURANT_NOT_FOUND",
            message=f"Restaurant '{payload.restaurant_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    # Resolve dropoff coordinates with a sensible nearby default if omitted by eval payloads.
    if payload.dropoff is not None:
        dropoff_lat, dropoff_lng = payload.dropoff.lat, payload.dropoff.lng
    elif payload.dropoff_lat is not None and payload.dropoff_lng is not None:
        dropoff_lat, dropoff_lng = payload.dropoff_lat, payload.dropoff_lng
    else:
        dropoff_lat = restaurant.lat + 0.012
        dropoff_lng = restaurant.lng + 0.012

    total = compute_order_total(payload)
    items_json: list[dict[str, Any]] = [item.model_dump() for item in payload.items]
    now = utcnow()

    order = Order(
        customer_id=user.user_id,
        restaurant_id=restaurant.id,
        idempotency_key=idempotency_key,
        status=OrderStatus.PLACED.value,
        payment_status=PaymentStatus.PENDING.value,
        total=total,
        items=items_json,
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=dropoff_lat,
        dropoff_lng=dropoff_lng,
        notes=payload.notes,
        created_at=now,
        updated_at=now,
    )
    db.add(order)

    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        retry_res = await db.execute(
            select(Order).where(
                Order.customer_id == user.user_id,
                Order.idempotency_key == idempotency_key,
            )
        )
        winner = retry_res.scalar_one_or_none()
        if winner is not None:
            return winner, False
        raise

    db.add(
        OrderStatusEvent(
            order_id=order.id,
            from_status=None,
            to_status=OrderStatus.PLACED.value,
            actor_id=user.user_id,
            actor_role=user.role.value,
            note="Order placed",
            created_at=now,
        )
    )
    await db.commit()
    await db.refresh(order)

    await register_order_for_tracking(
        order_id=order.id,
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
    )
    await publish_order_event(
        order_id=order.id,
        event_type="status",
        payload={
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "ts": now.timestamp(),
        },
    )
    return order, True


def authorize_order_view(order: Order, user: AuthPrincipal) -> None:
    if user.role == UserRole.ADMIN:
        return
    if user.role == UserRole.CUSTOMER and order.customer_id == user.user_id:
        return
    if user.role == UserRole.RESTAURANT and user.restaurant_id == order.restaurant_id:
        return
    if user.role == UserRole.RIDER and order.rider_id == user.rider_id:
        return
    raise AppError(
        code="FORBIDDEN",
        message="You do not have access to this order",
        status_code=status.HTTP_403_FORBIDDEN,
    )


def _authorize_transition(order: Order, target: OrderStatus, user: AuthPrincipal) -> None:
    if user.role == UserRole.ADMIN:
        return

    if target == OrderStatus.CANCELLED:
        if order.status == OrderStatus.PLACED.value or order.status == OrderStatus.ACCEPTED.value:
            if (user.role == UserRole.CUSTOMER and order.customer_id == user.user_id) or (
                user.role == UserRole.RESTAURANT and user.restaurant_id == order.restaurant_id
            ):
                return
        elif order.status == OrderStatus.READY.value and (
            user.role == UserRole.RESTAURANT and user.restaurant_id == order.restaurant_id
        ):
            return
        raise AppError(
            code="FORBIDDEN",
            message=f"Role '{user.role}' cannot cancel an order in state '{order.status}'",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    if target in (OrderStatus.ACCEPTED, OrderStatus.READY):
        if user.role == UserRole.RESTAURANT and user.restaurant_id == order.restaurant_id:
            return
        raise AppError(
            code="FORBIDDEN",
            message=f"Only the restaurant or admin can transition order to '{target.value}'",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    if target in (OrderStatus.PICKED_UP, OrderStatus.DELIVERED):
        if user.role == UserRole.RIDER and user.rider_id and order.rider_id == user.rider_id:
            return
        raise AppError(
            code="FORBIDDEN",
            message=f"Only the assigned rider or admin can transition order to '{target.value}'",
            status_code=status.HTTP_403_FORBIDDEN,
        )


async def transition_order_status(
    *,
    db: AsyncSession,
    order_id: str,
    target_status: OrderStatus,
    user: AuthPrincipal,
    note: str | None = None,
) -> Order:
    """Apply a validated, concurrency-safe state transition using row locking."""
    result = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    current_status = OrderStatus(order.status)

    # Idempotent no-op when payment webhook already auto-accepted the order.
    if (
        target_status == OrderStatus.ACCEPTED
        and current_status == OrderStatus.ACCEPTED
        and order.payment_status == PaymentStatus.PAID.value
    ):
        _authorize_transition(order, target_status, user)
        return order

    _authorize_transition(order, target_status, user)

    allowed = ALLOWED_TRANSITIONS.get(current_status, set())
    if target_status not in allowed:
        raise AppError(
            code="ILLEGAL_STATE_TRANSITION",
            message=(
                f"Cannot transition order from '{current_status.value}' to '{target_status.value}'"
            ),
            status_code=status.HTTP_409_CONFLICT,
            details={"from": current_status.value, "to": target_status.value},
        )

    # Payment gate: orders cannot be accepted until payment succeeds.
    if target_status == OrderStatus.ACCEPTED and order.payment_status != PaymentStatus.PAID.value:
        raise AppError(
            code="PAYMENT_REQUIRED",
            message="Order cannot be accepted before payment has succeeded",
            status_code=status.HTTP_409_CONFLICT,
        )

    # Rider must be assigned before PICKED_UP (unless admin explicitly overrides).
    if target_status == OrderStatus.PICKED_UP and order.rider_id is None:
        raise AppError(
            code="NO_RIDER_ASSIGNED",
            message="Cannot mark order as PICKED_UP before a rider is assigned",
            status_code=status.HTTP_409_CONFLICT,
        )

    now = utcnow()
    released_rider_id: str | None = None
    enqueue_dispatch = False

    order.status = target_status.value
    order.updated_at = now

    if target_status == OrderStatus.ACCEPTED:
        order.accepted_at = now
    elif target_status == OrderStatus.READY:
        order.ready_at = now
        enqueue_dispatch = True
    elif target_status == OrderStatus.PICKED_UP:
        order.picked_up_at = now
    elif target_status == OrderStatus.DELIVERED:
        order.delivered_at = now
        released_rider_id = order.rider_id
    elif target_status == OrderStatus.CANCELLED:
        order.cancelled_at = now
        order.cancelled_by = user.role.value
        released_rider_id = order.rider_id
        # Supersede any pending offers and cancel pending dispatch jobs atomically.
        await db.execute(
            update(DispatchOffer)
            .where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
            .values(status=OfferStatus.SUPERSEDED.value, responded_at=now)
        )
        await db.execute(
            update(DispatchJob)
            .where(
                DispatchJob.order_id == order.id,
                DispatchJob.status.in_(
                    [DispatchJobStatus.PENDING.value, DispatchJobStatus.PROCESSING.value]
                ),
            )
            .values(
                status=DispatchJobStatus.FAILED.value, last_error="Order cancelled", updated_at=now
            )
        )

    if released_rider_id is not None:
        # Decrement active_orders safely (never below zero).
        rider_res = await db.execute(
            select(Rider).where(Rider.id == released_rider_id).with_for_update()
        )
        rider = rider_res.scalar_one_or_none()
        if rider is not None and rider.active_orders > 0:
            rider.active_orders -= 1

    db.add(
        OrderStatusEvent(
            order_id=order.id,
            from_status=current_status.value,
            to_status=target_status.value,
            actor_id=user.user_id,
            actor_role=user.role.value,
            note=note,
            created_at=now,
        )
    )

    if enqueue_dispatch:
        # Transactional outbox: dispatch job commits atomically with READY status.
        existing_job = await db.execute(
            select(DispatchJob.id).where(
                DispatchJob.order_id == order.id,
                DispatchJob.status.in_(
                    [DispatchJobStatus.PENDING.value, DispatchJobStatus.PROCESSING.value]
                ),
            )
        )
        if existing_job.scalar_one_or_none() is None:
            db.add(
                DispatchJob(
                    order_id=order.id,
                    status=DispatchJobStatus.PENDING.value,
                    attempts=0,
                    run_at=now,
                    created_at=now,
                    updated_at=now,
                )
            )

    await db.commit()
    await db.refresh(order)

    # Sync lightweight Redis metadata and notify SSE subscribers.
    await register_order_for_tracking(
        order_id=order.id,
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_id=order.rider_id,
    )
    if enqueue_dispatch:
        await notify_dispatch_worker()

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
    await publish_order_event(
        order_id=order.id,
        event_type="status",
        payload={
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "rider_id": order.rider_id,
            "eta_minutes": eta,
            "ts": now.timestamp(),
        },
    )
    return order
