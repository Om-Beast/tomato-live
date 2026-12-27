from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import func, select

from app.config import settings
from app.db import db
from app.location_store import now_ts
from app.models import Offer, Order, Rider
from app.runtime import rt
from app.security import Principal, require_roles
from app.services import support

router = APIRouter(prefix="/api/admin", tags=["ops / admin"])


@router.get("/metrics", summary="Live dispatch metrics")
async def metrics(_: Principal = Depends(require_roles("admin"))):
    async with db.tx() as s:
        by_status = dict((await s.execute(select(Order.status, func.count()).group_by(Order.status))).all())
        offers = dict((await s.execute(select(Offer.status, func.count()).group_by(Offer.status))).all())
        waiting = (await s.execute(select(func.count()).select_from(Order).where(
            Order.status == "READY", Order.rider_id.is_(None)))).scalar_one()
    online = await rt.store.count_online(now_ts() - settings.rider_offline_seconds)
    d = rt.dispatcher
    return {"orders_by_status": by_status, "offers_by_status": offers, "ready_waiting_for_rider": waiting,
            "riders_online": online, "surge": d.surge if d else None, "dispatcher": dict(d.stats) if d else {},
            "sse_subscribers": rt.bus.subscriber_count()}


@router.get("/integrity", summary="Invariant checks: double assignment / over-capacity must be 0")
async def integrity(_: Principal = Depends(require_roles("admin"))):
    async with db.tx() as s:
        multi_accept = (await s.execute(select(Offer.order_id).where(Offer.status == "ACCEPTED")
                                        .group_by(Offer.order_id).having(func.count() > 1))).scalars().all()
        over_cap = (await s.execute(select(Rider.id).where(Rider.active_orders > Rider.capacity))).scalars().all()
        actual = dict((await s.execute(select(Order.rider_id, func.count()).where(
            Order.rider_id.is_not(None), Order.status.in_(["READY", "PICKED_UP"])).group_by(Order.rider_id))).all())
        riders = (await s.execute(select(Rider.id, Rider.active_orders, Rider.capacity))).all()
        mismatched = (await s.execute(select(Order.id).join(Offer, Offer.order_id == Order.id).where(
            Offer.status == "ACCEPTED", Order.rider_id.is_not(None), Offer.rider_id != Order.rider_id))).scalars().all()
    drift = [rid for rid, n, _ in riders if n != actual.get(rid, 0)]
    over_by_orders = [rid for rid, _, cap in riders if actual.get(rid, 0) > cap]
    ok = not (multi_accept or over_cap or drift or over_by_orders or mismatched)
    return {"ok": ok, "orders_with_multiple_accepted_offers": multi_accept, "riders_over_capacity": over_cap + over_by_orders,
            "riders_with_counter_drift": drift, "orders_rider_mismatch": mismatched}


@router.get("/delays", summary="Ops view: active orders classified by delay reason")
async def delays(_: Principal = Depends(require_roles("admin"))):
    return await support.delay_report()
