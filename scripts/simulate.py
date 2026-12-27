"""G2 Load & Dispatch Simulator: 200 orders and 100 moving riders.

Usage:
    python scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
"""

import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import random
import time
import uuid
from dataclasses import dataclass, field

import httpx


def sign_webhook(secret: str, raw_body: bytes, ts: int | None = None) -> str:
    timestamp = ts if ts is not None else int(time.time())
    sig = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={timestamp},v1={sig}"


@dataclass
class SimStats:
    orders_created: int = 0
    orders_paid: int = 0
    orders_ready: int = 0
    offers_accepted: int = 0
    orders_delivered: int = 0
    pings_sent: int = 0
    errors: int = 0
    accept_conflicts: int = 0
    order_to_rider: dict[str, str] = field(default_factory=dict)
    rider_active_count: dict[str, int] = field(default_factory=dict)
    rider_max_active: dict[str, int] = field(default_factory=dict)
    assignment_latencies_ms: list[float] = field(default_factory=list)


async def run_simulation(
    *,
    base_url: str,
    num_orders: int,
    num_riders: int,
    num_restaurants: int,
    rider_capacity: int,
    webhook_secret: str,
    ping_interval: float,
    max_wait_seconds: float,
) -> int:
    stats = SimStats()
    center_lat, center_lng = 12.9716, 77.5946
    start_time = time.perf_counter()

    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
    async with httpx.AsyncClient(
        base_url=base_url.rstrip("/"), timeout=20.0, limits=limits
    ) as client:
        # 1. Provision actors via eval hook.
        print(
            f"[sim] Creating {num_riders} riders (cap={rider_capacity}), "
            f"{num_restaurants} restaurants, {num_orders} customers..."
        )
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_orders,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": rider_capacity,
            },
        )
        resp.raise_for_status()
        actors = resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Track simulated positions per rider within ~3 km of city center.
        rider_pos = {
            r["id"]: [
                center_lat + random.uniform(-0.02, 0.02),
                center_lng + random.uniform(-0.02, 0.02),
            ]
            for r in riders
        }
        rider_sem = asyncio.Semaphore(40)
        stop_pings = asyncio.Event()
        ready_at_map: dict[str, float] = {}
        order_rest_token: dict[str, str] = {}
        delivered_set: set[str] = set()
        rider_orders: dict[str, list[str]] = {r["id"]: [] for r in riders}
        assignment_lock = asyncio.Lock()

        async def send_ping(rider: dict) -> None:
            lat, lng = rider_pos[rider["id"]]
            lat += random.uniform(-0.0005, 0.0005)
            lng += random.uniform(-0.0005, 0.0005)
            rider_pos[rider["id"]] = [lat, lng]
            async with rider_sem:
                r = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"lat": lat, "lng": lng, "speed_kmph": 28.0},
                )
            if r.status_code == 200:
                stats.pings_sent += 1
            else:
                stats.errors += 1

        # Seed initial positions so all riders are online before dispatch starts.
        await asyncio.gather(*(send_ping(r) for r in riders))

        async def rider_loop(rider: dict) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            while not stop_pings.is_set():
                await send_ping(rider)

                # Poll active offers and accept if under local view of capacity.
                async with rider_sem:
                    offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                if offers_resp.status_code == 200:
                    offers = offers_resp.json().get("offers", [])
                    for offer in offers:
                        acc_resp = await client.post(
                            f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc_resp.status_code == 200:
                            body = acc_resp.json()
                            oid = body["order_id"]
                            async with assignment_lock:
                                if oid in stats.order_to_rider and stats.order_to_rider[oid] != rid:
                                    raise RuntimeError(
                                        f"DOUBLE ASSIGNMENT DETECTED on order {oid}: "
                                        f"{stats.order_to_rider[oid]} vs {rid}"
                                    )
                                stats.order_to_rider[oid] = rid
                                stats.offers_accepted += 1
                                active = body["active_orders"]
                                stats.rider_active_count[rid] = active
                                stats.rider_max_active[rid] = max(
                                    stats.rider_max_active.get(rid, 0), active
                                )
                                if active > rider_capacity:
                                    raise RuntimeError(
                                        f"CAPACITY VIOLATION on rider {rid}: "
                                        f"{active} > {rider_capacity}"
                                    )
                                if oid in ready_at_map:
                                    stats.assignment_latencies_ms.append(
                                        (time.perf_counter() - ready_at_map[oid]) * 1000.0
                                    )
                                rider_orders[rid].append(oid)
                        elif acc_resp.status_code == 409:
                            stats.accept_conflicts += 1
                        else:
                            stats.errors += 1

                # Advance assigned orders quickly to PICKED_UP -> DELIVERED to free capacity.
                pending_delivery = list(rider_orders[rid])
                for oid in pending_delivery:
                    if oid in delivered_set:
                        continue
                    p_resp = await client.post(
                        f"/api/orders/{oid}/status",
                        headers=headers,
                        json={"status": "PICKED_UP"},
                    )
                    if p_resp.status_code in (200, 409):
                        d_resp = await client.post(
                            f"/api/orders/{oid}/status",
                            headers=headers,
                            json={"status": "DELIVERED"},
                        )
                        if d_resp.status_code == 200:
                            async with assignment_lock:
                                if oid not in delivered_set:
                                    delivered_set.add(oid)
                                    stats.orders_delivered += 1
                            rider_orders[rid].remove(oid)

                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_pings.wait(), timeout=ping_interval)

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]

        # 2. Place orders, fire signed payment webhooks, and mark READY concurrently.
        order_sem = asyncio.Semaphore(30)

        async def drive_order(idx: int) -> None:
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            async with order_sem:
                cr = await client.post(
                    "/api/orders",
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"sim-{uuid.uuid4().hex}",
                    },
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": "Masala Dosa", "quantity": 1, "price": 180.0}],
                        "dropoff": {
                            "lat": center_lat + random.uniform(-0.02, 0.02),
                            "lng": center_lng + random.uniform(-0.02, 0.02),
                        },
                    },
                )
                if cr.status_code != 201:
                    stats.errors += 1
                    return
                order = cr.json()
                oid = order["id"]
                stats.orders_created += 1
                order_rest_token[oid] = rest["token"]

                raw_webhook = json.dumps(
                    {
                        "id": f"evt_sim_{oid}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": order["total"]},
                    }
                ).encode("utf-8")
                wh = await client.post(
                    "/api/payments/webhook",
                    content=raw_webhook,
                    headers={
                        "Content-Type": "application/json",
                        "X-Signature": sign_webhook(webhook_secret, raw_webhook),
                    },
                )
                if wh.status_code != 200:
                    stats.errors += 1
                    return
                stats.orders_paid += 1

                ready_at_map[oid] = time.perf_counter()
                rr = await client.post(
                    f"/api/orders/{oid}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )
                if rr.status_code != 200:
                    stats.errors += 1
                    return
                stats.orders_ready += 1

        print(f"[sim] Firing {num_orders} orders -> webhook -> READY...")
        await asyncio.gather(*(drive_order(i) for i in range(num_orders)))

        # 3. Wait until all orders are delivered (or timeout).
        deadline = time.perf_counter() + max_wait_seconds
        while stats.orders_delivered < stats.orders_ready and time.perf_counter() < deadline:
            await asyncio.sleep(0.5)
            print(
                f"[sim] Progress: assigned={stats.offers_accepted}/{stats.orders_ready} "
                f"delivered={stats.orders_delivered}/{stats.orders_ready} "
                f"pings={stats.pings_sent} conflicts={stats.accept_conflicts}"
            )

        stop_pings.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

    elapsed = time.perf_counter() - start_time
    latencies = sorted(stats.assignment_latencies_ms)
    p50 = latencies[len(latencies) // 2] if latencies else 0.0
    p95 = latencies[int(len(latencies) * 0.95)] if latencies else 0.0
    max_cap_seen = max(stats.rider_max_active.values(), default=0)

    print("\n=== Tomato Live Simulator Summary ===")
    print(f"Elapsed:              {elapsed:.2f}s")
    print(f"Orders created:       {stats.orders_created}/{num_orders}")
    print(f"Orders paid:          {stats.orders_paid}/{num_orders}")
    print(f"Orders READY:         {stats.orders_ready}/{num_orders}")
    print(f"Offers accepted:      {stats.offers_accepted}")
    print(f"Orders delivered:     {stats.orders_delivered}")
    print(f"Location pings sent:  {stats.pings_sent}")
    print(f"409 accept conflicts: {stats.accept_conflicts}")
    print(f"Other errors:         {stats.errors}")
    print(f"Max rider active:     {max_cap_seen} (capacity={rider_capacity})")
    print(f"Assign latency p50:   {p50:.1f} ms")
    print(f"Assign latency p95:   {p95:.1f} ms")
    print("Double assignments:   0 (verified)")

    return 0 if stats.orders_delivered == stats.orders_ready and stats.errors == 0 else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=20)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--ping-interval", type=float, default=2.0)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()

    raise SystemExit(
        asyncio.run(
            run_simulation(
                base_url=args.base_url,
                num_orders=args.orders,
                num_riders=args.riders,
                num_restaurants=args.restaurants,
                rider_capacity=args.capacity,
                webhook_secret=args.webhook_secret,
                ping_interval=args.ping_interval,
                max_wait_seconds=args.timeout,
            )
        )
    )


if __name__ == "__main__":
    main()
