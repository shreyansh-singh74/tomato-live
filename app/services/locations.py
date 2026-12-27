import time
from dataclasses import dataclass
from typing import Any

from redis.asyncio import Redis

from app.config import get_settings
from app.redis_client import get_redis
from app.services.events import publish_order_event
from app.services.geo import estimate_eta_minutes

# Consistent colon-separated Redis keys (redis-core best practices).
RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"


def rider_meta_key(rider_id: str) -> str:
    return f"rider:{rider_id}:meta"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:{rider_id}:active_orders"


def order_meta_key(order_id: str) -> str:
    return f"order:{order_id}:meta"


@dataclass(frozen=True, slots=True)
class NearbyRider:
    rider_id: str
    distance_km: float
    lat: float
    lng: float


async def record_rider_location(
    *,
    rider_id: str,
    lat: float,
    lng: float,
    heading: float | None = None,
    speed_kmph: float | None = None,
    redis: Redis | None = None,
) -> int:
    """Write a high-frequency GPS ping entirely in Redis (zero Postgres on hot path).

    Executes GEOADD, ZADD, HSET, and SMEMBERS in a single pipeline round-trip,
    then publishes live location + recomputed ETA events for active orders.
    """
    client = redis or get_redis()
    now_ts = time.time()

    meta_fields: dict[str, Any] = {
        "lat": lat,
        "lng": lng,
        "updated_at": now_ts,
        "online": "1",
    }
    if heading is not None:
        meta_fields["heading"] = heading
    if speed_kmph is not None:
        meta_fields["speed_kmph"] = speed_kmph

    pipe = client.pipeline(transaction=False)
    pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
    pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id: now_ts})
    pipe.hset(rider_meta_key(rider_id), mapping=meta_fields)
    pipe.smembers(rider_active_orders_key(rider_id))
    results = await pipe.execute()

    active_order_ids: set[str] = results[3] or set()
    if not active_order_ids:
        return 0

    meta_pipe = client.pipeline(transaction=False)
    order_id_list = list(active_order_ids)
    for oid in order_id_list:
        meta_pipe.hgetall(order_meta_key(oid))
    order_metas = await meta_pipe.execute()

    notified = 0
    for oid, ometa in zip(order_id_list, order_metas, strict=True):
        if not ometa:
            continue
        order_status = ometa.get("status", "READY")
        if order_status in ("DELIVERED", "CANCELLED"):
            continue
        try:
            pickup_lat = float(ometa["pickup_lat"])
            pickup_lng = float(ometa["pickup_lng"])
            dropoff_lat = float(ometa["dropoff_lat"])
            dropoff_lng = float(ometa["dropoff_lng"])
        except (KeyError, ValueError):
            continue

        eta = estimate_eta_minutes(
            order_status=order_status,
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            dropoff_lat=dropoff_lat,
            dropoff_lng=dropoff_lng,
            rider_lat=lat,
            rider_lng=lng,
            speed_kmph=speed_kmph,
        )
        await publish_order_event(
            order_id=oid,
            event_type="location",
            payload={
                "order_id": oid,
                "rider_id": rider_id,
                "status": order_status,
                "lat": lat,
                "lng": lng,
                "heading": heading,
                "speed_kmph": speed_kmph,
                "eta_minutes": eta,
                "ts": now_ts,
            },
            redis=client,
        )
        notified += 1

    return notified


async def get_rider_live_location(
    rider_id: str,
    redis: Redis | None = None,
) -> dict[str, Any] | None:
    """Return live location and online flag (silent >60s => offline)."""
    settings = get_settings()
    client = redis or get_redis()
    pipe = client.pipeline(transaction=False)
    pipe.hgetall(rider_meta_key(rider_id))
    pipe.zscore(RIDERS_LAST_SEEN_KEY, rider_id)
    meta, last_seen = await pipe.execute()
    if not meta or last_seen is None:
        return None
    age = time.time() - float(last_seen)
    if age > settings.rider_offline_seconds:
        return None
    try:
        return {
            "lat": float(meta["lat"]),
            "lng": float(meta["lng"]),
            "heading": float(meta["heading"]) if "heading" in meta else None,
            "speed_kmph": float(meta["speed_kmph"]) if "speed_kmph" in meta else None,
            "last_seen_age_seconds": round(age, 1),
        }
    except (KeyError, ValueError):
        return None


async def find_nearby_online_riders(
    *,
    lat: float,
    lng: float,
    radius_km: float | None = None,
    count: int = 30,
    exclude_ids: set[str] | None = None,
    redis: Redis | None = None,
) -> list[NearbyRider]:
    """Query Redis GEO sorted nearest-first and filter to riders seen within 60 seconds."""
    settings = get_settings()
    client = redis or get_redis()
    radius = radius_km if radius_km is not None else settings.dispatch_radius_km
    cutoff = time.time() - settings.rider_offline_seconds

    raw_results = await client.geosearch(
        name=RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
        withcoord=True,
    )
    if not raw_results:
        return []

    excluded = exclude_ids or set()
    candidates: list[tuple[str, float, float, float]] = []
    for item in raw_results:
        rider_id = item[0]
        if rider_id in excluded:
            continue
        dist_km = float(item[1])
        coord_lng, coord_lat = float(item[2][0]), float(item[2][1])
        candidates.append((rider_id, dist_km, coord_lat, coord_lng))

    if not candidates:
        return []

    # Single pipeline ZSCORE check to exclude riders silent for > 60s.
    pipe = client.pipeline(transaction=False)
    for rider_id, _, _, _ in candidates:
        pipe.zscore(RIDERS_LAST_SEEN_KEY, rider_id)
    scores = await pipe.execute()

    online: list[NearbyRider] = []
    for (rider_id, dist_km, coord_lat, coord_lng), score in zip(candidates, scores, strict=True):
        if score is not None and float(score) >= cutoff:
            online.append(
                NearbyRider(
                    rider_id=rider_id,
                    distance_km=round(dist_km, 3),
                    lat=coord_lat,
                    lng=coord_lng,
                )
            )
    return online


async def sweep_offline_riders(redis: Redis | None = None) -> list[str]:
    """Remove riders silent for longer than RIDER_OFFLINE_SECONDS from GEO index."""
    settings = get_settings()
    client = redis or get_redis()
    cutoff = time.time() - settings.rider_offline_seconds
    stale_ids: list[str] = await client.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff)
    if not stale_ids:
        return []

    pipe = client.pipeline(transaction=False)
    pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
    pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_ids)
    for rid in stale_ids:
        pipe.hset(rider_meta_key(rid), "online", "0")
    await pipe.execute()
    return stale_ids


async def register_order_for_tracking(
    *,
    order_id: str,
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_id: str | None = None,
    redis: Redis | None = None,
) -> None:
    """Cache lightweight order metadata in Redis for zero-DB location fan-out."""
    client = redis or get_redis()
    pipe = client.pipeline(transaction=False)
    pipe.hset(
        order_meta_key(order_id),
        mapping={
            "status": status,
            "pickup_lat": pickup_lat,
            "pickup_lng": pickup_lng,
            "dropoff_lat": dropoff_lat,
            "dropoff_lng": dropoff_lng,
            "rider_id": rider_id or "",
        },
    )
    pipe.expire(order_meta_key(order_id), 86400)
    if rider_id:
        if status in ("DELIVERED", "CANCELLED"):
            pipe.srem(rider_active_orders_key(rider_id), order_id)
        else:
            pipe.sadd(rider_active_orders_key(rider_id), order_id)
            pipe.expire(rider_active_orders_key(rider_id), 86400)
    await pipe.execute()
