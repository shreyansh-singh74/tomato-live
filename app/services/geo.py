import math

from app.config import get_settings

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance between two coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def estimate_eta_minutes(
    *,
    order_status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    speed_kmph: float | None = None,
) -> float | None:
    """Compute a realistic ETA in minutes based on current order stage and rider position."""
    settings = get_settings()
    if order_status in ("DELIVERED", "CANCELLED"):
        return 0.0

    # Clamp speed to a sensible urban band so GPS noise doesn't yield wild ETAs.
    effective_speed = speed_kmph if (speed_kmph is not None and 5.0 <= speed_kmph <= 60.0) else None
    speed = effective_speed or settings.avg_rider_speed_kmph

    prep_leg_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    delivery_mins = (prep_leg_km / speed) * 60.0

    if order_status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            remaining_km = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
            return round(max(1.0, (remaining_km / speed) * 60.0), 1)
        return round(max(1.0, delivery_mins), 1)

    if order_status == "READY":
        if rider_lat is not None and rider_lng is not None:
            to_pickup_km = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
            return round(max(1.0, ((to_pickup_km + prep_leg_km) / speed) * 60.0), 1)
        return round(max(2.0, delivery_mins + 3.0), 1)

    # PLACED or ACCEPTED: include kitchen prep buffer.
    return round(max(5.0, settings.prep_buffer_minutes + delivery_mins), 1)
