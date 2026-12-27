import hashlib
import hmac
import time
from datetime import UTC, datetime
from decimal import Decimal

from fastapi import status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.errors import AppError
from app.models import Order, OrderStatus, OrderStatusEvent, PaymentEvent, PaymentStatus
from app.schemas import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.events import publish_order_event
from app.services.locations import register_order_for_tracking


def verify_webhook_signature(
    *,
    raw_body: bytes,
    signature_header: str | None,
    secret: str | None = None,
    tolerance_seconds: int | None = None,
) -> int:
    """Verify X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>.

    Protects against both forgery (constant-time HMAC comparison) and replay
    attacks (enforcing a strict timestamp freshness window).
    """
    settings = get_settings()
    signing_secret = secret if secret is not None else settings.payment_webhook_secret
    tolerance = (
        tolerance_seconds if tolerance_seconds is not None else settings.webhook_tolerance_seconds
    )

    if not signature_header:
        raise AppError(
            code="INVALID_SIGNATURE",
            message="Missing X-Signature header",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    parsed: dict[str, str] = {}
    for segment in signature_header.split(","):
        if "=" not in segment:
            continue
        key, val = segment.split("=", 1)
        parsed[key.strip()] = val.strip()

    ts_raw = parsed.get("t")
    sig_hex = parsed.get("v1")
    if not ts_raw or not sig_hex:
        raise AppError(
            code="INVALID_SIGNATURE",
            message="X-Signature header must have format: t=<unix>,v1=<hex>",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    try:
        timestamp = int(ts_raw)
    except ValueError as exc:
        raise AppError(
            code="INVALID_SIGNATURE",
            message="Invalid timestamp in X-Signature header",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc

    now_ts = int(time.time())
    if abs(now_ts - timestamp) > tolerance:
        raise AppError(
            code="WEBHOOK_EXPIRED",
            message="Webhook timestamp is outside the allowed replay window",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    signed_payload = f"{ts_raw}.".encode() + raw_body
    expected_hex = hmac.new(
        signing_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected_hex.lower(), sig_hex.lower()):
        raise AppError(
            code="INVALID_SIGNATURE",
            message="Webhook HMAC signature verification failed",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    return timestamp


async def process_payment_webhook(
    *,
    db: AsyncSession,
    payload: PaymentWebhookPayload,
) -> PaymentWebhookResponse:
    """Process a verified payment webhook idempotently.

    On payment.succeeded, marks payment_status=PAID and auto-transitions
    PLACED -> ACCEPTED inside the same transaction.
    """
    # Fast-path duplicate check before locking order.
    dup_check = await db.execute(select(PaymentEvent).where(PaymentEvent.event_id == payload.id))
    if dup_check.scalar_one_or_none() is not None:
        order_res = await db.execute(select(Order).where(Order.id == payload.data.order_id))
        order = order_res.scalar_one_or_none()
        return PaymentWebhookResponse(
            received=True,
            duplicate=True,
            order_id=payload.data.order_id,
            order_status=order.status if order else "UNKNOWN",
            payment_status=order.payment_status if order else "UNKNOWN",
        )

    order_res = await db.execute(
        select(Order).where(Order.id == payload.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(
            code="ORDER_NOT_FOUND",
            message=f"Order '{payload.data.order_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    now = datetime.now(UTC)
    payment_event = PaymentEvent(
        event_id=payload.id,
        order_id=order.id,
        event_type=payload.type,
        amount=Decimal(str(payload.data.amount)).quantize(Decimal("0.01")),
        raw_payload=payload.model_dump(),
        received_at=now,
    )
    db.add(payment_event)

    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        refreshed = await db.execute(select(Order).where(Order.id == payload.data.order_id))
        existing_order = refreshed.scalar_one_or_none()
        return PaymentWebhookResponse(
            received=True,
            duplicate=True,
            order_id=payload.data.order_id,
            order_status=existing_order.status if existing_order else "UNKNOWN",
            payment_status=existing_order.payment_status if existing_order else "UNKNOWN",
        )

    status_changed = False
    if payload.type == "payment.succeeded":
        order.payment_status = PaymentStatus.PAID.value
        if order.status == OrderStatus.PLACED.value:
            order.status = OrderStatus.ACCEPTED.value
            order.accepted_at = now
            status_changed = True
            db.add(
                OrderStatusEvent(
                    order_id=order.id,
                    from_status=OrderStatus.PLACED.value,
                    to_status=OrderStatus.ACCEPTED.value,
                    actor_id=payload.id,
                    actor_role="payment_webhook",
                    note="Auto-accepted after payment succeeded",
                    created_at=now,
                )
            )
        order.updated_at = now
    elif payload.type == "payment.failed" and order.payment_status != PaymentStatus.PAID.value:
        order.payment_status = PaymentStatus.FAILED.value
        order.updated_at = now

    await db.commit()
    await db.refresh(order)

    if status_changed:
        await register_order_for_tracking(
            order_id=order.id,
            status=order.status,
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            dropoff_lat=order.dropoff_lat,
            dropoff_lng=order.dropoff_lng,
            rider_id=order.rider_id,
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

    return PaymentWebhookResponse(
        received=True,
        duplicate=False,
        order_id=order.id,
        order_status=order.status,
        payment_status=order.payment_status,
    )
