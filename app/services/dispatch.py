"""Dispatch engine: offers READY orders to the nearest available rider, one rider at a time.

Correctness (no double assignment, no over-capacity) does NOT depend on this loop being the only
one running. It is guaranteed by the database:

  1. one PENDING offer per order        -> partial unique index uq_offers_one_pending_per_order
  2. one ACCEPTED offer per order       -> partial unique index uq_offers_one_accepted_per_order
  3. acceptance = one transaction of three compare-and-set updates:
        offers : PENDING -> ACCEPTED   WHERE status='PENDING' AND expires_at > now
        orders : rider_id NULL -> me   WHERE rider_id IS NULL AND status='READY'
        riders : active_orders + 1     WHERE active_orders < capacity
     If any of the three matches 0 rows the whole transaction rolls back. Postgres row locks make
     concurrent attempts queue up; the loser re-evaluates the WHERE clause and matches 0 rows.
  4. CHECK (active_orders <= capacity) on riders as a last line of defence.

So the dispatcher only has to be *good* (pick the right rider); the database makes it *safe*.
Lock order everywhere is offers -> orders -> riders, so these transactions cannot deadlock.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import defaultdict
from datetime import timedelta

from sqlalchemy import and_, exists, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import db
from app.errors import AppError, conflict, forbidden
from app.geo import angle_between, bearing_deg, haversine_km
from app.location_store import now_ts
from app.models import Offer, OfferStatus, Order, OrderStatus, Restaurant, Rider, aware, new_id, utcnow
from app.runtime import rt
from app.services.orders import add_event, iso, order_to_dict, publish

log = logging.getLogger("tomato.dispatch")
PENDING = OfferStatus.PENDING.value


class _Rollback(Exception):
    """Abort a transaction and surface an AppError after rollback."""

    def __init__(self, err: AppError):
        self.err = err


class Dispatcher:
    def __init__(self) -> None:
        self._wake = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._tick_lock = asyncio.Lock()
        self.surge: float = 1.0
        self.stats = defaultdict(int)

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        await self._rebuild_rider_order_index()
        self._tasks = [asyncio.create_task(self._dispatch_loop(), name="dispatch-loop"),
                       asyncio.create_task(self._sweeper_loop(), name="offline-sweeper")]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(BaseException):
                await t

    def wake(self) -> None:
        self._wake.set()

    async def _rebuild_rider_order_index(self) -> None:
        async with db.tx() as s:
            rows = (await s.execute(select(Order.id, Order.rider_id).where(
                Order.rider_id.is_not(None), Order.status.in_(["READY", "PICKED_UP"])))).all()
        for order_id, rider_id in rows:
            await rt.store.add_rider_order(rider_id, order_id)

    async def _dispatch_loop(self) -> None:
        while True:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout=settings.dispatch_tick_seconds)
            self._wake.clear()
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("dispatch tick failed")
                await asyncio.sleep(0.5)

    async def _sweeper_loop(self) -> None:
        while True:
            await asyncio.sleep(5)
            try:
                await self.sweep_offline()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("offline sweep failed")

    # ------------------------------------------------------------------ the tick
    async def tick(self) -> int:
        async with self._tick_lock:
            now = utcnow()
            await self.expire_offers()
            async with db.tx() as s:
                rows = (await s.execute(
                    select(Order, Restaurant).join(Restaurant, Restaurant.id == Order.restaurant_id)
                    .where(Order.status == OrderStatus.READY.value, Order.rider_id.is_(None),
                           ~exists().where(and_(Offer.order_id == Order.id, Offer.status == PENDING)))
                    .order_by(Order.ready_at).limit(300))).all()
                if not rows:
                    self.surge = 1.0
                    return 0
                pending_by_rider = dict((await s.execute(
                    select(Offer.rider_id, func.count()).where(Offer.status == PENDING).group_by(Offer.rider_id))).all())
                order_ids = [o.id for o, _ in rows]
                recent = now - timedelta(seconds=120)
                excluded: dict[str, set[str]] = defaultdict(set)
                for oid, rid in (await s.execute(select(Offer.order_id, Offer.rider_id).where(
                        Offer.order_id.in_(order_ids), Offer.created_at >= recent,
                        Offer.status.in_([OfferStatus.REJECTED.value, OfferStatus.EXPIRED.value])))).all():
                    excluded[oid].add(rid)
                # Orders already on a rider but not yet picked up: candidates for batching.
                carrying: dict[str, list[tuple[Order, Restaurant]]] = defaultdict(list)
                if settings.batching_enabled:
                    for o, r in (await s.execute(
                            select(Order, Restaurant).join(Restaurant, Restaurant.id == Order.restaurant_id)
                            .where(Order.status == OrderStatus.READY.value, Order.rider_id.is_not(None)))).all():
                        carrying[o.rider_id].append((o, r))

            online_since = now_ts() - settings.rider_offline_seconds
            online = await rt.store.count_online(online_since)
            # Surge = waiting orders per online rider. Above 1 we widen the search radius and
            # favour batching so one rider trip serves two orders.
            self.surge = round(max(1.0, len(rows) / max(1, online)), 2)
            rider_cache: dict[str, Rider] = {}
            offered = 0
            for order, restaurant in rows:
                if await self._offer_one(order, restaurant, pending_by_rider, excluded[order.id], carrying,
                                         rider_cache, online_since):
                    offered += 1
            self.stats["ticks"] += 1
            return offered

    async def _offer_one(self, order: Order, rest: Restaurant, pending_by_rider: dict, excluded: set[str],
                         carrying: dict, rider_cache: dict, online_since: float) -> bool:
        base = settings.dispatch_radius_km * min(2.0, self.surge ** 0.5)
        radii = sorted({round(base, 2), round(min(base * 2, settings.dispatch_max_radius_km), 2),
                        settings.dispatch_max_radius_km})
        for radius in radii:
            cands = await rt.store.nearby(rest.lat, rest.lng, radius, 40, online_since)
            cands = [(rid, d) for rid, d in cands if rid not in excluded]
            if not cands:
                continue
            missing = [rid for rid, _ in cands if rid not in rider_cache]
            if missing:
                async with db.tx() as s:
                    for r in (await s.execute(select(Rider).where(Rider.id.in_(missing)))).scalars():
                        rider_cache[r.id] = r
            best: tuple[float, str, float, str | None] | None = None
            drop_bearing = bearing_deg(rest.lat, rest.lng, order.delivery_lat, order.delivery_lng)
            for rid, dist in cands:
                r = rider_cache.get(rid)
                if r is None:
                    continue
                slots = r.capacity - r.active_orders - pending_by_rider.get(rid, 0)
                if slots <= 0:
                    continue
                score, batched_with = dist, None
                if r.active_orders > 0:
                    score += 1.0  # spread load: prefer idle riders unless batching makes sense
                    for other, orest in carrying.get(rid, []):
                        same_pickup = haversine_km(orest.lat, orest.lng, rest.lat, rest.lng) <= settings.batch_pickup_radius_km
                        near_drop = haversine_km(other.delivery_lat, other.delivery_lng, order.delivery_lat,
                                                 order.delivery_lng) <= settings.batch_drop_radius_km
                        same_dir = angle_between(drop_bearing, bearing_deg(orest.lat, orest.lng, other.delivery_lat,
                                                                           other.delivery_lng)) <= 35
                        if same_pickup and (near_drop or same_dir):
                            score -= 3.0 if self.surge > 1.0 else 2.0
                            batched_with = other.id
                            break
                if best is None or score < best[0]:
                    best = (score, rid, dist, batched_with)
            if best is None:
                continue
            _, rid, dist, batched_with = best
            if await self._create_offer(order, rid, dist, batched_with):
                pending_by_rider[rid] = pending_by_rider.get(rid, 0) + 1
                return True
            return False
        self.stats["no_rider_available"] += 1
        return False

    async def _create_offer(self, order: Order, rider_id: str, dist: float, batched_with: str | None) -> bool:
        now = utcnow()
        try:
            async with db.tx() as s:
                still = (await s.execute(select(Order.id).where(Order.id == order.id, Order.rider_id.is_(None),
                                                                Order.status == OrderStatus.READY.value))).first()
                if not still:
                    return False
                s.add(Offer(id=new_id("ofr"), order_id=order.id, rider_id=rider_id, status=PENDING,
                            distance_km=round(dist, 3), batched_with=batched_with, created_at=now,
                            expires_at=now + timedelta(seconds=settings.offer_timeout_seconds)))
        except IntegrityError:
            # Another dispatcher instance already has an open offer for this order. Fine.
            self.stats["offer_insert_conflicts"] += 1
            return False
        self.stats["offers_created"] += 1
        return True

    async def expire_offers(self) -> int:
        now = utcnow()
        async with db.tx() as s:
            res = await s.execute(update(Offer).where(Offer.status == PENDING, Offer.expires_at <= now)
                                  .values(status=OfferStatus.EXPIRED.value, responded_at=now)
                                  .returning(Offer.id))
            n = len(res.all())
        if n:
            self.stats["offers_expired"] += n
        return n

    # ------------------------------------------------------------------ rider actions
    async def accept(self, rider_id: str, offer_id: str) -> dict:
        events: list[dict] = []

        async def _tx(s: AsyncSession) -> dict:
            offer = await s.get(Offer, offer_id)
            if offer is None or offer.rider_id != rider_id:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found for this rider", {"offer_id": offer_id})
            if offer.status == OfferStatus.ACCEPTED.value:
                o = await s.get(Order, offer.order_id)  # idempotent retry of a successful accept
                return {"offer_id": offer.id, "order_id": offer.order_id, "status": "ACCEPTED",
                        "idempotent_replay": True, "order": order_to_dict(o)}
            now = utcnow()
            if offer.status != PENDING:
                code = "OFFER_EXPIRED" if offer.status == OfferStatus.EXPIRED.value else "OFFER_NOT_PENDING"
                raise conflict(code, f"Offer is {offer.status}", {"offer_status": offer.status})
            # 1) offer: PENDING -> ACCEPTED, only while it is still inside its 30 s window.
            r1 = await s.execute(update(Offer).where(Offer.id == offer_id, Offer.status == PENDING,
                                                     Offer.expires_at > now)
                                 .values(status=OfferStatus.ACCEPTED.value, responded_at=now).returning(Offer.id))
            if r1.first() is None:
                fresh = await s.get(Offer, offer_id, populate_existing=True)
                if fresh.status == OfferStatus.ACCEPTED.value:  # a concurrent duplicate accept won
                    o = await s.get(Order, offer.order_id, populate_existing=True)
                    return {"offer_id": offer_id, "order_id": o.id, "status": "ACCEPTED",
                            "idempotent_replay": True, "order": order_to_dict(o)}
                if fresh.status == PENDING and aware(fresh.expires_at) <= now:
                    raise conflict("OFFER_EXPIRED", "The 30 second acceptance window has passed; the order "
                                   "has moved to the next rider", {"expired_at": iso(fresh.expires_at)})
                raise conflict("OFFER_NOT_PENDING", f"Offer is {fresh.status}", {"offer_status": fresh.status})
            # 2) order: claim it only if nobody else holds it.
            r2 = await s.execute(update(Order).where(Order.id == offer.order_id, Order.rider_id.is_(None),
                                                     Order.status == OrderStatus.READY.value)
                                 .values(rider_id=rider_id, assigned_at=now, updated_at=now,
                                         batch_with=offer.batched_with, version=Order.version + 1)
                                 .returning(Order.id))
            if r2.first() is None:
                raise _Rollback(conflict("ORDER_ALREADY_ASSIGNED", "Order is no longer available"))
            # 3) rider: take a capacity slot only if one is free.
            r3 = await s.execute(update(Rider).where(Rider.id == rider_id, Rider.active_orders < Rider.capacity)
                                 .values(active_orders=Rider.active_orders + 1).returning(Rider.active_orders))
            if r3.first() is None:
                raise _Rollback(conflict("RIDER_AT_CAPACITY", "You are already carrying your maximum number of orders"))
            o = await s.get(Order, offer.order_id, populate_existing=True)
            events.append(await add_event(s, o, "RIDER_ASSIGNED", {"rider_id": rider_id, "offer_id": offer_id,
                                                                   "batched_with": offer.batched_with}))
            return {"offer_id": offer_id, "order_id": o.id, "status": "ACCEPTED", "order": order_to_dict(o)}

        try:
            result = await db.run(_tx)
        except _Rollback as rb:
            self.stats["accept_conflicts"] += 1
            raise rb.err
        except IntegrityError:
            # uq_offers_one_accepted_per_order or ck_rider_capacity fired: DB refused a double assignment.
            self.stats["accept_conflicts"] += 1
            raise conflict("ORDER_ALREADY_ASSIGNED", "Order is no longer available")
        if not result.get("idempotent_replay"):
            self.stats["offers_accepted"] += 1
            await rt.store.add_rider_order(rider_id, result["order_id"])
            await publish(events)
        return result

    async def reject(self, rider_id: str, offer_id: str) -> dict:
        async with db.tx() as s:
            offer = await s.get(Offer, offer_id)
            if offer is None or offer.rider_id != rider_id:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found for this rider", {"offer_id": offer_id})
            res = await s.execute(update(Offer).where(Offer.id == offer_id, Offer.status == PENDING)
                                  .values(status=OfferStatus.REJECTED.value, responded_at=utcnow()).returning(Offer.id))
            if res.first() is None:
                raise conflict("OFFER_NOT_PENDING", f"Offer is {offer.status}", {"offer_status": offer.status})
        self.stats["offers_rejected"] += 1
        self.wake()  # move on to the next rider immediately
        return {"offer_id": offer_id, "order_id": offer.order_id, "status": "REJECTED"}

    async def pending_offers(self, rider_id: str) -> list[dict]:
        now = utcnow()
        async with db.tx() as s:
            rows = (await s.execute(
                select(Offer, Order, Restaurant).join(Order, Order.id == Offer.order_id)
                .join(Restaurant, Restaurant.id == Order.restaurant_id)
                .where(Offer.rider_id == rider_id, Offer.status == PENDING, Offer.expires_at > now)
                .order_by(Offer.created_at))).all()
        return [{"offer_id": of.id, "order_id": of.order_id, "status": of.status,
                 "expires_at": iso(of.expires_at),
                 "expires_in_seconds": max(0, round((aware(of.expires_at) - now).total_seconds(), 1)),
                 "distance_km": of.distance_km, "batched_with": of.batched_with,
                 "pickup": {"restaurant_id": r.id, "name": r.name, "lat": r.lat, "lng": r.lng},
                 "dropoff": {"lat": o.delivery_lat, "lng": o.delivery_lng}} for of, o, r in rows]

    # ------------------------------------------------------------------ riders going silent
    async def sweep_offline(self) -> list[str]:
        now = now_ts()
        gone = await rt.store.sweep_offline(now - settings.rider_offline_seconds)
        if gone:
            async with db.tx() as s:
                await s.execute(update(Offer).where(Offer.rider_id.in_(gone), Offer.status == PENDING)
                                .values(status=OfferStatus.EXPIRED.value, responded_at=utcnow()))
            self.stats["riders_went_offline"] += len(gone)
            for rid in gone:
                for oid in await rt.store.rider_orders(rid):
                    await rt.bus.publish(oid, {"type": "rider_offline", "order_id": oid, "rider_id": rid,
                                               "at": iso(utcnow())})
            self.wake()
        await self._reassign_abandoned(now)
        return gone

    async def _reassign_abandoned(self, now: float) -> None:
        """Rider accepted but went silent before pickup: give the order back to dispatch."""
        async with db.tx() as s:
            rows = (await s.execute(select(Order.id, Order.rider_id).where(
                Order.status == OrderStatus.READY.value, Order.rider_id.is_not(None)))).all()
        if not rows:
            return
        locs = await rt.store.get_many(list({r for _, r in rows}))
        limit = settings.rider_offline_seconds + settings.reassign_after_offline_seconds
        for order_id, rider_id in rows:
            loc = locs.get(rider_id)
            if loc is not None and now - loc["ts"] <= limit:
                continue
            await self.revoke(order_id, rider_id, reason="rider_offline")

    async def revoke(self, order_id: str, rider_id: str, reason: str) -> bool:
        events: list[dict] = []

        async def _tx(s: AsyncSession) -> bool:
            now = utcnow()
            await s.execute(update(Offer).where(Offer.order_id == order_id, Offer.rider_id == rider_id,
                                                Offer.status == OfferStatus.ACCEPTED.value)
                            .values(status=OfferStatus.REVOKED.value, responded_at=now))
            res = await s.execute(update(Order).where(Order.id == order_id, Order.rider_id == rider_id,
                                                      Order.status == OrderStatus.READY.value)
                                  .values(rider_id=None, assigned_at=None, batch_with=None, updated_at=now,
                                          version=Order.version + 1).returning(Order.id))
            if res.first() is None:
                raise _Rollback(conflict("NOOP", "order moved on"))
            await s.execute(update(Rider).where(Rider.id == rider_id, Rider.active_orders > 0)
                            .values(active_orders=Rider.active_orders - 1))
            o = await s.get(Order, order_id, populate_existing=True)
            events.append(await add_event(s, o, "RIDER_UNASSIGNED", {"rider_id": rider_id, "reason": reason}))
            return True

        try:
            await db.run(_tx)
        except _Rollback:
            return False
        self.stats["orders_reassigned"] += 1
        await rt.store.remove_rider_order(rider_id, order_id)
        await publish(events)
        self.wake()
        return True


async def forbid_other_rider(principal, rider_id: str) -> None:
    if not principal.is_admin and (principal.role != "rider" or principal.id != rider_id):
        raise forbidden("You can only act as yourself")
