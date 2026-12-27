from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import select

from app.config import settings
from app.db import db
from app.errors import not_found
from app.location_store import now_ts
from app.models import Order, Restaurant, Rider
from app.runtime import rt
from app.schemas import LocationPing
from app.security import Principal, current_principal
from app.services.dispatch import forbid_other_rider
from app.services.orders import iso, tracking_view
from app.models import utcnow

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _dispatcher():
    assert rt.dispatcher is not None
    return rt.dispatcher


@router.post("/{rider_id}/location", summary="Rider GPS ping (expected every ~5 s)")
async def ping_location(rider_id: str, body: LocationPing, p: Principal = Depends(current_principal)):
    """Hot path: one atomic Redis call, zero SQL writes. Out-of-order pings (older `ts` than the
    last stored one) are ignored. Riders that stop pinging for 60 s are marked offline and drop
    out of dispatch. If the rider is carrying orders, subscribers get a `location` event with a
    fresh ETA."""
    await forbid_other_rider(p, rider_id)
    now = now_ts()
    ts = body.ts if body.ts is not None else now
    if ts > 1e12:  # milliseconds
        ts /= 1000.0
    ts = min(ts, now)  # never trust a clock that is ahead of ours
    if now - ts > settings.rider_offline_seconds:
        return {"rider_id": rider_id, "accepted": False, "reason": "STALE_PING"}
    rec = await rt.store.update(rider_id, body.lat, body.lng, ts)
    if rec is None:
        return {"rider_id": rider_id, "accepted": False, "reason": "OUT_OF_ORDER_PING"}

    active = await rt.store.rider_orders(rider_id)
    if active:
        async with db.tx() as s:
            rows = (await s.execute(select(Order, Restaurant).join(Restaurant, Restaurant.id == Order.restaurant_id)
                                    .where(Order.id.in_(active)))).all()
        for o, r in rows:
            if o.rider_id != rider_id or o.status in ("DELIVERED", "CANCELLED"):
                await rt.store.remove_rider_order(rider_id, o.id)  # self-heal a stale index entry
                continue
            t = await tracking_view(o, r)
            await rt.bus.publish(o.id, {"type": "rider_location", "order_id": o.id, "rider_id": rider_id,
                                        "status": o.status, "lat": body.lat, "lng": body.lng,
                                        "eta_seconds": t["eta_seconds"], "eta_at": t["eta_at"], "phase": t["phase"],
                                        "at": iso(utcnow())})
    return {"rider_id": rider_id, "accepted": True, "online": True, "active_orders": sorted(active)}


@router.get("/{rider_id}/offers", summary="Open delivery offers for this rider")
async def list_offers(rider_id: str, p: Principal = Depends(current_principal)):
    await forbid_other_rider(p, rider_id)
    return {"offers": await _dispatcher().pending_offers(rider_id)}


@router.post("/{rider_id}/offers/{offer_id}/accept", summary="Accept an offer (within 30 s)")
async def accept_offer(rider_id: str, offer_id: str, p: Principal = Depends(current_principal)):
    """409 OFFER_EXPIRED if the 30 s window passed (the order has already moved on), 409
    ORDER_ALREADY_ASSIGNED / RIDER_AT_CAPACITY if the atomic claim fails. Re-sending an accept
    that already succeeded returns 200 again (idempotent)."""
    await forbid_other_rider(p, rider_id)
    return await _dispatcher().accept(rider_id, offer_id)


@router.post("/{rider_id}/offers/{offer_id}/reject", summary="Decline an offer; it moves to the next rider now")
async def reject_offer(rider_id: str, offer_id: str, p: Principal = Depends(current_principal)):
    await forbid_other_rider(p, rider_id)
    return await _dispatcher().reject(rider_id, offer_id)


@router.get("/{rider_id}", summary="Rider profile, load and last known position")
async def get_rider(rider_id: str, p: Principal = Depends(current_principal)):
    await forbid_other_rider(p, rider_id)
    async with db.tx() as s:
        r = await s.get(Rider, rider_id)
        if r is None:
            raise not_found("rider", rider_id)
        orders = (await s.execute(select(Order.id, Order.status).where(
            Order.rider_id == rider_id, Order.status.in_(["READY", "PICKED_UP"])))).all()
    loc = await rt.store.get(rider_id)
    online = bool(loc and now_ts() - loc["ts"] <= settings.rider_offline_seconds)
    return {"id": r.id, "name": r.name, "capacity": r.capacity, "active_orders": r.active_orders,
            "online": online, "location": ({"lat": loc["lat"], "lng": loc["lng"],
                                            "last_seen_seconds_ago": round(now_ts() - loc["ts"], 1)} if loc else None),
            "orders": [{"id": i, "status": st} for i, st in orders]}
