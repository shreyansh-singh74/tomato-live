"""Fast unit tests covering core invariants without requiring external services."""

import hashlib
import hmac
import time
from decimal import Decimal

import pytest

from app.errors import AppError
from app.models import OrderStatus, UserRole
from app.schemas import CreateOrderRequest, OrderItemInput
from app.security import create_access_token, decode_access_token, hash_password, verify_password
from app.services.geo import estimate_eta_minutes, haversine_km
from app.services.orders import ALLOWED_TRANSITIONS, compute_order_total
from app.services.payments import verify_webhook_signature


def test_password_hash_and_verify() -> None:
    hashed = hash_password("super-secret-123")
    assert hashed.startswith("scrypt$")
    assert verify_password("super-secret-123", hashed) is True
    assert verify_password("wrong-password", hashed) is False


def test_jwt_roundtrip_and_invalid_token() -> None:
    token = create_access_token(
        user_id="user-1",
        role=UserRole.RIDER,
        email="r1@example.com",
        rider_id="rider-99",
    )
    principal = decode_access_token(token)
    assert principal.user_id == "user-1"
    assert principal.role == UserRole.RIDER
    assert principal.rider_id == "rider-99"

    with pytest.raises(AppError) as exc_info:
        decode_access_token("not.a.valid.jwt")
    assert exc_info.value.status_code == 401
    assert exc_info.value.code == "INVALID_TOKEN"


def test_haversine_and_eta_progress() -> None:
    # ~1.11 km per 0.01 deg latitude
    dist = haversine_km(12.9716, 77.5946, 12.9816, 77.5946)
    assert 1.05 <= dist <= 1.15

    eta_far = estimate_eta_minutes(
        order_status="PICKED_UP",
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        dropoff_lat=13.0016,
        dropoff_lng=77.5946,
        rider_lat=12.9716,
        rider_lng=77.5946,
        speed_kmph=25.0,
    )
    eta_near = estimate_eta_minutes(
        order_status="PICKED_UP",
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        dropoff_lat=13.0016,
        dropoff_lng=77.5946,
        rider_lat=12.9966,
        rider_lng=77.5946,
        speed_kmph=25.0,
    )
    assert eta_far is not None and eta_near is not None
    assert eta_near < eta_far

    assert (
        estimate_eta_minutes(
            order_status="DELIVERED",
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            dropoff_lat=13.0,
            dropoff_lng=77.6,
        )
        == 0.0
    )


def test_order_total_computation() -> None:
    req = CreateOrderRequest(
        restaurant_id="rest-1",
        items=[
            OrderItemInput(name="Biryani", quantity=2, price=220.50),
            OrderItemInput(name="Lassi", quantity=1, price=60.00),
        ],
    )
    assert compute_order_total(req) == Decimal("501.00")

    req_explicit = CreateOrderRequest(restaurant_id="rest-1", total=350.5)
    assert compute_order_total(req_explicit) == Decimal("350.50")


def test_state_machine_allowed_transitions() -> None:
    assert OrderStatus.ACCEPTED in ALLOWED_TRANSITIONS[OrderStatus.PLACED]
    assert OrderStatus.DELIVERED not in ALLOWED_TRANSITIONS[OrderStatus.PLACED]
    assert OrderStatus.PICKED_UP not in ALLOWED_TRANSITIONS[OrderStatus.ACCEPTED]
    assert ALLOWED_TRANSITIONS[OrderStatus.DELIVERED] == set()
    assert ALLOWED_TRANSITIONS[OrderStatus.CANCELLED] == set()


def test_webhook_signature_valid_forged_and_replayed() -> None:
    secret = "whsec_aiopen_r2_test"
    body = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"o1","amount":100}}'
    now = int(time.time())
    valid_sig = hmac.new(
        secret.encode("utf-8"),
        f"{now}.".encode() + body,
        hashlib.sha256,
    ).hexdigest()

    assert (
        verify_webhook_signature(
            raw_body=body,
            signature_header=f"t={now},v1={valid_sig}",
            secret=secret,
            tolerance_seconds=300,
        )
        == now
    )

    # Forged signature rejected
    with pytest.raises(AppError) as forged:
        verify_webhook_signature(
            raw_body=body,
            signature_header=f"t={now},v1={'0' * 64}",
            secret=secret,
            tolerance_seconds=300,
        )
    assert forged.value.status_code == 401
    assert forged.value.code == "INVALID_SIGNATURE"

    # Tampered body rejected
    with pytest.raises(AppError) as tampered:
        verify_webhook_signature(
            raw_body=body.replace(b"100", b"1"),
            signature_header=f"t={now},v1={valid_sig}",
            secret=secret,
            tolerance_seconds=300,
        )
    assert tampered.value.code == "INVALID_SIGNATURE"

    # Stale timestamp (replay attack) rejected
    old_ts = now - 600
    old_sig = hmac.new(
        secret.encode("utf-8"),
        f"{old_ts}.".encode() + body,
        hashlib.sha256,
    ).hexdigest()
    with pytest.raises(AppError) as replay:
        verify_webhook_signature(
            raw_body=body,
            signature_header=f"t={old_ts},v1={old_sig}",
            secret=secret,
            tolerance_seconds=300,
        )
    assert replay.value.status_code == 401
    assert replay.value.code == "WEBHOOK_EXPIRED"
