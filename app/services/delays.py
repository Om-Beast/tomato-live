"""Deterministic delay classification. Used by ops (GET /api/admin/delays) and as a tool by the AI.

The AI never decides *why* an order is late on its own; it reads the reasons computed here.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from app.geo import haversine_km
from app.models import Order, Restaurant, aware

LATE_TOLERANCE_S = 300

DESCRIPTIONS = {
    "PAYMENT_PENDING": "Payment has not been confirmed yet",
    "RESTAURANT_NOT_RESPONDING": "Restaurant has not accepted the order yet",
    "KITCHEN_DELAY": "Food is taking longer than the restaurant's usual preparation time",
    "NO_RIDER_AVAILABLE": "Food is ready but no rider has accepted it yet",
    "RIDER_OFFERS_DECLINED": "Several nearby riders let the offer time out or declined it",
    "RIDER_OFFLINE": "The assigned rider's app stopped sending location updates",
    "RIDER_FAR_FROM_RESTAURANT": "The assigned rider is still far from the restaurant",
    "WAITING_FOR_PICKUP": "Rider has not picked up the ready food yet",
    "LONG_DISTANCE": "Delivery address is far from the restaurant",
    "RUNNING_LATE": "Current estimate is later than the time promised at checkout",
}


def classify_delay(o: Order, r: Restaurant, tracking: dict, offers_tried: int, now: datetime) -> dict:
    reasons: list[dict] = []

    def add(code: str, **detail):
        reasons.append({"code": code, "description": DESCRIPTIONS[code], **detail})

    created = aware(o.created_at)
    status = o.status
    if status in ("DELIVERED", "CANCELLED"):
        late = None
        if status == "DELIVERED" and o.promised_at and o.delivered_at:
            late = round((aware(o.delivered_at) - aware(o.promised_at)).total_seconds())
        return {"order_id": o.id, "status": status, "is_late": bool(late and late > LATE_TOLERANCE_S),
                "late_by_seconds": late, "primary_reason": None, "reasons": []}

    if o.payment_status == "PENDING" and (now - created).total_seconds() > 120 and status == "PLACED":
        add("PAYMENT_PENDING", waiting_seconds=round((now - created).total_seconds()))
    if status == "PLACED" and (now - created).total_seconds() > 180:
        add("RESTAURANT_NOT_RESPONDING", waiting_seconds=round((now - created).total_seconds()))
    if status == "ACCEPTED" and o.accepted_at:
        cooking = (now - aware(o.accepted_at)).total_seconds()
        if cooking > r.avg_prep_seconds + 300:
            add("KITCHEN_DELAY", cooking_seconds=round(cooking), usual_prep_seconds=r.avg_prep_seconds)
    if status == "READY":
        waited = (now - aware(o.ready_at)).total_seconds() if o.ready_at else 0
        if o.rider_id is None:
            if waited > 60:
                add("NO_RIDER_AVAILABLE", waiting_seconds=round(waited), offers_tried=offers_tried)
            if offers_tried >= 3:
                add("RIDER_OFFERS_DECLINED", offers_tried=offers_tried)
        else:
            rider = tracking.get("rider")
            if rider and not rider["online"]:
                add("RIDER_OFFLINE", last_seen_seconds_ago=rider["last_seen_seconds_ago"])
            elif rider:
                d = haversine_km(rider["lat"], rider["lng"], r.lat, r.lng)
                if d > 3.0:
                    add("RIDER_FAR_FROM_RESTAURANT", distance_km=round(d, 2))
            if waited > 600:
                add("WAITING_FOR_PICKUP", waiting_seconds=round(waited))
    if status == "PICKED_UP":
        rider = tracking.get("rider")
        if rider and not rider["online"]:
            add("RIDER_OFFLINE", last_seen_seconds_ago=rider["last_seen_seconds_ago"])
    trip = haversine_km(r.lat, r.lng, o.delivery_lat, o.delivery_lng)
    if trip > 7:
        add("LONG_DISTANCE", distance_km=round(trip, 2))

    late_by = None
    if tracking.get("eta_seconds") is not None and o.promised_at:
        projected = now + timedelta(seconds=tracking["eta_seconds"])
        late_by = round((projected - aware(o.promised_at)).total_seconds())
        if late_by > LATE_TOLERANCE_S:
            add("RUNNING_LATE", late_by_seconds=late_by)
    return {"order_id": o.id, "status": status,
            "is_late": bool(late_by is not None and late_by > LATE_TOLERANCE_S) or any(
                x["code"] in {"KITCHEN_DELAY", "NO_RIDER_AVAILABLE", "RIDER_OFFLINE"} for x in reasons),
            "late_by_seconds": late_by, "primary_reason": reasons[0]["code"] if reasons else None,
            "reasons": reasons}
