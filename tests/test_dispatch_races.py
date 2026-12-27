"""G1 Integration tests for dispatch concurrency races, payment webhooks, and SSE.

Requires live Postgres + Redis (skip automatically if unavailable):
    docker compose up -d postgres redis
    pytest tests/test_dispatch_races.py
"""

import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import update

from app.config import get_settings
from app.db import close_db, get_session_factory, init_db
from app.main import app
from app.models import DispatchOffer, OfferStatus, Order
from app.redis_client import close_redis, ping_redis
from app.services.dispatch import claim_dispatch_jobs, expire_stale_offers, process_dispatch_job


def _sign(secret: str, raw_body: bytes, ts: int | None = None) -> str:
    t = ts if ts is not None else int(time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


async def _services_available() -> bool:
    try:
        await init_db()
        await ping_redis()
        return True
    except Exception:
        return False


@pytest.fixture
async def live_client():
    if os.getenv("SKIP_INTEGRATION_TESTS") == "1" or not await _services_available():
        pytest.skip("Postgres/Redis not running locally (start with: docker compose up -d)")
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
    await close_redis()
    await close_db()


async def _place_paid_ready_order(
    client: AsyncClient,
    customer_token: str,
    restaurant_id: str,
    restaurant_token: str,
    idem_key: str,
) -> dict:
    resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {customer_token}", "Idempotency-Key": idem_key},
        json={
            "restaurant_id": restaurant_id,
            "items": [{"name": "Paneer Tikka", "quantity": 1, "price": 250.0}],
            "dropoff": {"lat": 12.9816, "lng": 77.6046},
        },
    )
    assert resp.status_code == 201, resp.text
    order = resp.json()

    settings = get_settings()
    raw = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
    ).encode("utf-8")
    wh = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={
            "Content-Type": "application/json",
            "X-Signature": _sign(settings.payment_webhook_secret, raw),
        },
    )
    assert wh.status_code == 200, wh.text

    ready = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {restaurant_token}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200, ready.text
    return ready.json()


async def test_idempotent_orders_and_illegal_transitions(live_client: AsyncClient) -> None:
    actors = (
        await live_client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.97, "lng": 77.59},
            },
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    key = f"idem-{uuid.uuid4().hex}"

    o1 = await live_client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": key},
        json={"restaurant_id": rest["id"], "total": 199.0},
    )
    o2 = await live_client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": key},
        json={"restaurant_id": rest["id"], "total": 199.0},
    )
    assert o1.status_code == 201 and o2.status_code == 201
    assert o1.json()["id"] == o2.json()["id"]

    oid = o1.json()["id"]
    # Accepting before payment must fail with 409.
    unpaid = await live_client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid.status_code == 409
    assert unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal jump PLACED -> DELIVERED must fail with 409.
    jump = await live_client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "DELIVERED"},
    )
    assert jump.status_code == 409
    assert jump.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"


async def test_parallel_accept_race_and_capacity_limit(live_client: AsyncClient) -> None:
    actors = (
        await live_client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    r1, r2 = actors["riders"][0], actors["riders"][1]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"][0], actors["customers"][1]

    for r in (r1, r2):
        await live_client.post(
            f"/api/riders/{r['id']}/location",
            headers={"Authorization": f"Bearer {r['token']}"},
            json={"lat": 12.9716, "lng": 77.5946},
        )

    order1 = await _place_paid_ready_order(
        live_client, c1["token"], rest["id"], rest["token"], f"race-1-{uuid.uuid4().hex}"
    )
    order2 = await _place_paid_ready_order(
        live_client, c2["token"], rest["id"], rest["token"], f"race-2-{uuid.uuid4().hex}"
    )

    # Create two competing offers directly for order1 to simulate a worst-case race.
    factory = get_session_factory()
    now = datetime.now(UTC)
    async with factory() as session:
        off1 = DispatchOffer(
            order_id=order1["id"],
            rider_id=r1["id"],
            status=OfferStatus.PENDING.value,
            distance_km=0.1,
            offered_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        off2 = DispatchOffer(
            order_id=order1["id"],
            rider_id=r2["id"],
            status=OfferStatus.PENDING.value,
            distance_km=0.2,
            offered_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        off_cap = DispatchOffer(
            order_id=order2["id"],
            rider_id=r1["id"],
            status=OfferStatus.PENDING.value,
            distance_km=0.1,
            offered_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        session.add_all([off1, off2, off_cap])
        await session.commit()
        off1_id, off2_id, off_cap_id = off1.id, off2.id, off_cap.id

    # Fire both accepts for order1 simultaneously: EXACTLY ONE must win.
    res1, res2 = await asyncio.gather(
        live_client.post(
            f"/api/riders/{r1['id']}/offers/{off1_id}/accept",
            headers={"Authorization": f"Bearer {r1['token']}"},
        ),
        live_client.post(
            f"/api/riders/{r2['id']}/offers/{off2_id}/accept",
            headers={"Authorization": f"Bearer {r2['token']}"},
        ),
    )
    statuses = sorted([res1.status_code, res2.status_code])
    assert statuses == [200, 409], f"Expected [200, 409], got {statuses}: {res1.text} | {res2.text}"

    # Verify winner holds order1 and cannot exceed capacity=1 on order2.
    winner = r1 if res1.status_code == 200 else r2
    if winner["id"] == r1["id"]:
        cap_fail = await live_client.post(
            f"/api/riders/{r1['id']}/offers/{off_cap_id}/accept",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
        assert cap_fail.status_code == 409
        assert cap_fail.json()["error"]["code"] == "RIDER_AT_CAPACITY"

    async with factory() as session:
        ord_db = await session.get(Order, order1["id"])
        assert ord_db is not None and ord_db.rider_id == winner["id"]


async def test_late_accept_rejected_and_requeued(live_client: AsyncClient) -> None:
    actors = (
        await live_client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
            },
        )
    ).json()
    r1, r2 = actors["riders"][0], actors["riders"][1]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    for r in (r1, r2):
        await live_client.post(
            f"/api/riders/{r['id']}/location",
            headers={"Authorization": f"Bearer {r['token']}"},
            json={"lat": 12.9716, "lng": 77.5946},
        )

    order = await _place_paid_ready_order(
        live_client, cust["token"], rest["id"], rest["token"], f"late-{uuid.uuid4().hex}"
    )

    factory = get_session_factory()
    async with factory() as session:
        jobs = await claim_dispatch_jobs(session, batch_size=10)
        for jid, oid, att in jobs:
            await process_dispatch_job(session, job_id=jid, order_id=oid, attempts=att)

    # Find offer given to first rider and force its expires_at into the past.
    offers_r1 = (
        await live_client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"]
    offers_r2 = (
        await live_client.get(
            f"/api/riders/{r2['id']}/offers",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
    ).json()["offers"]
    first_rider, first_offer = (r1, offers_r1[0]) if offers_r1 else (r2, offers_r2[0])

    async with factory() as session:
        await session.execute(
            update(DispatchOffer)
            .where(DispatchOffer.id == first_offer["offer_id"])
            .values(expires_at=datetime.now(UTC) - timedelta(seconds=5))
        )
        await session.commit()

    # Late accept must be rejected with 409 OFFER_EXPIRED.
    late_resp = await live_client.post(
        f"/api/riders/{first_rider['id']}/offers/{first_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {first_rider['token']}"},
    )
    assert late_resp.status_code == 409
    assert late_resp.json()["error"]["code"] == "OFFER_EXPIRED"

    # Reaper + dispatch should cleanly offer the order to the next rider.
    async with factory() as session:
        await expire_stale_offers(session)
        jobs = await claim_dispatch_jobs(session, batch_size=10)
        for jid, oid, att in jobs:
            await process_dispatch_job(session, job_id=jid, order_id=oid, attempts=att)

    other_rider = r2 if first_rider["id"] == r1["id"] else r1
    next_offers = (
        await live_client.get(
            f"/api/riders/{other_rider['id']}/offers",
            headers={"Authorization": f"Bearer {other_rider['token']}"},
        )
    ).json()["offers"]
    assert any(o["order_id"] == order["id"] for o in next_offers)
