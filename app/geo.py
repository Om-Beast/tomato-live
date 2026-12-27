"""Geometry + ETA model.

ETA = travel legs (haversine x road-winding factor / rider speed) + remaining kitchen prep +
fixed handover buffers. Rider speed is learned per rider from consecutive pings (EWMA) and
clamped to sane city values, so ETAs adapt to traffic instead of using one constant.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime

EARTH_RADIUS_KM = 6371.0088
ROAD_FACTOR = 1.35            # city roads are ~35% longer than the straight line
DEFAULT_SPEED_MPS = 5.5       # ~20 km/h average urban two-wheeler speed
MIN_SPEED_MPS, MAX_SPEED_MPS = 2.5, 12.0
PICKUP_BUFFER_S = 120         # parking + collecting food
DROPOFF_BUFFER_S = 90         # finding the door
ASSIGNMENT_WAIT_S = 60        # expected time to get a rider when none assigned yet


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lng2 - lng1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def angle_between(a: float, b: float) -> float:
    d = abs(a - b) % 360
    return 360 - d if d > 180 else d


def travel_seconds(distance_km: float, speed_mps: float | None) -> float:
    speed = min(max(speed_mps or DEFAULT_SPEED_MPS, MIN_SPEED_MPS), MAX_SPEED_MPS)
    return distance_km * 1000 * ROAD_FACTOR / speed


@dataclass
class EtaInput:
    status: str
    now: datetime
    restaurant_lat: float
    restaurant_lng: float
    delivery_lat: float
    delivery_lng: float
    prep_seconds: int
    accepted_at: datetime | None = None
    created_at: datetime | None = None
    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed_mps: float | None = None
    surge: float = 1.0


def estimate_eta(i: EtaInput) -> dict:
    """Returns {"eta_seconds", "phase", "components"}; eta_seconds is None for terminal orders."""
    if i.status in ("DELIVERED", "CANCELLED"):
        return {"eta_seconds": 0 if i.status == "DELIVERED" else None, "phase": i.status.lower(), "components": {}}

    drop_leg = travel_seconds(haversine_km(i.restaurant_lat, i.restaurant_lng, i.delivery_lat, i.delivery_lng),
                              i.rider_speed_mps)
    has_rider = i.rider_lat is not None and i.rider_lng is not None

    if i.status == "PICKED_UP":
        if has_rider:
            leg = travel_seconds(haversine_km(i.rider_lat, i.rider_lng, i.delivery_lat, i.delivery_lng),
                                 i.rider_speed_mps)
        else:
            leg = drop_leg
        comps = {"to_customer_s": round(leg), "dropoff_buffer_s": DROPOFF_BUFFER_S}
        return {"eta_seconds": round(leg + DROPOFF_BUFFER_S), "phase": "to_customer", "components": comps}

    # Kitchen time still to go.
    if i.status == "PLACED":
        prep_left = i.prep_seconds + 60  # + time for restaurant to accept
    elif i.status == "ACCEPTED" and i.accepted_at is not None:
        prep_left = max(0.0, i.prep_seconds - (i.now - i.accepted_at).total_seconds())
    else:
        prep_left = 0.0

    if has_rider:
        to_restaurant = travel_seconds(haversine_km(i.rider_lat, i.rider_lng, i.restaurant_lat, i.restaurant_lng),
                                       i.rider_speed_mps)
        wait_for = max(prep_left, to_restaurant)
        phase = "to_restaurant"
    else:
        to_restaurant = ASSIGNMENT_WAIT_S * max(1.0, i.surge) + travel_seconds(1.5, None)
        wait_for = max(prep_left, to_restaurant) if i.status == "READY" else max(prep_left, to_restaurant)
        phase = "awaiting_rider" if i.status == "READY" else "preparing"

    total = wait_for + PICKUP_BUFFER_S + drop_leg + DROPOFF_BUFFER_S
    comps = {"prep_left_s": round(prep_left), "rider_to_restaurant_s": round(to_restaurant),
             "pickup_buffer_s": PICKUP_BUFFER_S, "restaurant_to_customer_s": round(drop_leg),
             "dropoff_buffer_s": DROPOFF_BUFFER_S}
    return {"eta_seconds": round(total), "phase": phase, "components": comps}
