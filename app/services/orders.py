"""Order lifecycle: idempotent creation, the state machine, and read models.

State machine (anything else is rejected with 409 INVALID_TRANSITION):

    PLACED ──► ACCEPTED ──► READY ──► PICKED_UP ──► DELIVERED
      │            │          │
      └────────────┴──────────┴──► CANCELLED   (who may cancel depends on the stage, see CANCEL_RULES)

Every transition is a compare-and-set:  UPDATE orders SET status=:to ... WHERE id=:id AND status=:from
so two concurrent requests can never both apply a transition from the same state.
"""
from __future__ import annotations

import hashlib
import json
from datetime import timedelta

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import db
from app.errors import AppError, conflict, forbidden, not_found
from app.geo import EtaInput, estimate_eta, haversine_km
from app.location_store import now_ts
from app.models import (Customer, IdempotencyKey, Offer, OfferStatus, Order, OrderEvent, OrderStatus,
                        PaymentStatus, Restaurant, Rider, aware, new_id, utcnow)
from app.runtime import rt
from app.schemas import CreateOrderRequest
from app.security import Principal

S = OrderStatus
TRANSITIONS: dict[str, set[str]] = {
    S.PLACED: {S.ACCEPTED, S.CANCELLED},
    S.ACCEPTED: {S.READY, S.CANCELLED},
    S.READY: {S.PICKED_UP, S.CANCELLED},
    S.PICKED_UP: {S.DELIVERED},
    S.DELIVERED: set(),
    S.CANCELLED: set(),
}
TRANSITIONS = {k.value: {v.value for v in vs} for k, vs in TRANSITIONS.items()}

# Which role may move an order INTO a given status.
ACTOR_FOR = {"ACCEPTED": {"restaurant"}, "READY": {"restaurant"},
             "PICKED_UP": {"rider"}, "DELIVERED": {"rider"}}
# Who may cancel, by current status. Food that is cooking/cooked can't be cancelled by the customer;
# once a rider has picked it up nobody can cancel (it is delivered or handled by ops off-line).
CANCEL_RULES = {"PLACED": {"customer", "restaurant", "admin"},
                "ACCEPTED": {"restaurant", "admin"},
                "READY": {"restaurant", "admin"}}
TIMESTAMP_FOR = {"ACCEPTED": "accepted_at", "READY": "ready_at", "PICKED_UP": "picked_up_at",
                 "DELIVERED": "delivered_at", "CANCELLED": "cancelled_at"}
MAX_DELIVERY_KM = 25.0


def iso(dt) -> str | None:
    dt = aware(dt)
    return dt.isoformat().replace("+00:00", "Z") if dt else None


def order_to_dict(o: Order) -> dict:
    return {
        "id": o.id,
        "status": o.status,
        "rider_id": o.rider_id,
        "customer_id": o.customer_id,
        "restaurant_id": o.restaurant_id,
        "payment_status": o.payment_status,
        "items": o.items or [],
        "total_amount": round(o.total_amount or 0.0, 2),
        "delivery_location": {"lat": o.delivery_lat, "lng": o.delivery_lng},
        "batch_with": o.batch_with,
        "version": o.version,
        "promised_at": iso(o.promised_at),
        "created_at": iso(o.created_at),
        "updated_at": iso(o.updated_at),
        "timestamps": {k: iso(getattr(o, k)) for k in ("accepted_at", "ready_at", "assigned_at", "picked_up_at",
                                                        "delivered_at", "cancelled_at", "paid_at")},
        "cancel_reason": o.cancel_reason,
        "cancelled_by": o.cancelled_by,
    }


def event_payload(order: Order, seq: int, etype: str, data: dict | None = None) -> dict:
    return {"type": "order_event", "event": etype, "seq": seq, "order_id": order.id, "status": order.status,
            "rider_id": order.rider_id, "payment_status": order.payment_status, "data": data or {},
            "at": iso(utcnow())}


async def add_event(s: AsyncSession, order: Order, etype: str, data: dict | None = None) -> dict:
    """Append to the durable per-order log inside the caller's transaction. Returns the publishable event."""
    s.add(OrderEvent(order_id=order.id, seq=order.version, type=etype, data=data or {}))
    return event_payload(order, order.version, etype, data)


async def publish(events: list[dict]) -> None:
    for e in events:
        await rt.bus.publish(e["order_id"], e)


def can_view(p: Principal, o: Order) -> bool:
    return (p.is_admin or (p.role == "customer" and o.customer_id == p.id)
            or (p.role == "restaurant" and o.restaurant_id == p.id)
            or (p.role == "rider" and o.rider_id == p.id))


async def get_order_for(p: Principal, order_id: str, s: AsyncSession) -> Order:
    o = await s.get(Order, order_id)
    if o is None:
        raise not_found("order", order_id)
    if not can_view(p, o):
        # A rider who holds an open offer for this order may look at it.
        if p.role == "rider":
            offer = (await s.execute(select(Offer.id).where(Offer.order_id == order_id, Offer.rider_id == p.id)
                                     .limit(1))).first()
            if offer:
                return o
        raise not_found("order", order_id)  # don't leak existence of other people's orders
    return o


def _request_hash(body: CreateOrderRequest) -> str:
    return hashlib.sha256(json.dumps(body.model_dump(mode="json"), sort_keys=True).encode()).hexdigest()


async def create_order(p: Principal, body: CreateOrderRequest, idem_key: str | None) -> tuple[int, dict, bool]:
    if p.role != "customer":
        raise forbidden("Only customers can place orders")
    if idem_key is None and settings.idempotency_key_required:
        raise AppError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (e.g. a UUID) with POST /api/orders")
    if idem_key is not None and not (1 <= len(idem_key) <= 255):
        raise AppError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be 1-255 characters")
    req_hash = _request_hash(body)
    events: list[dict] = []

    async def _replay(s: AsyncSession) -> tuple[int, dict, bool] | None:
        row = await s.get(IdempotencyKey, (p.id, idem_key))
        if row is None:
            return None
        if row.request_hash != req_hash:
            raise conflict("IDEMPOTENCY_KEY_REUSED",
                           "This Idempotency-Key was already used with a different request body")
        return row.status_code, row.response, True

    async def _create(s: AsyncSession) -> tuple[int, dict, bool]:
        if idem_key is not None:
            replay = await _replay(s)
            if replay:
                return replay
            # Claim the key first. A concurrent request with the same key blocks here on the
            # primary key until we commit, then fails with IntegrityError and replays our result.
            claim = IdempotencyKey(principal_id=p.id, key=idem_key, request_hash=req_hash, status_code=0, response={})
            s.add(claim)
            await s.flush()

        restaurant = await s.get(Restaurant, body.restaurant_id)
        if restaurant is None:
            raise not_found("restaurant", body.restaurant_id)
        loc = body.delivery_location
        if loc is None:
            cust = await s.get(Customer, p.id)
            if cust is None or cust.home_lat is None:
                raise AppError(400, "VALIDATION_ERROR", "delivery_location {lat, lng} is required",
                               [{"field": "delivery_location", "message": "Field required"}])
            lat, lng = cust.home_lat, cust.home_lng
        else:
            lat, lng = loc.lat, loc.lng
        dist = haversine_km(restaurant.lat, restaurant.lng, lat, lng)
        if dist > MAX_DELIVERY_KM:
            raise AppError(422, "OUT_OF_DELIVERY_RANGE", f"Delivery location is {dist:.1f} km from the restaurant "
                           f"(max {MAX_DELIVERY_KM:.0f} km)")

        now = utcnow()
        eta = estimate_eta(EtaInput(status="PLACED", now=now, restaurant_lat=restaurant.lat,
                                    restaurant_lng=restaurant.lng, delivery_lat=lat, delivery_lng=lng,
                                    prep_seconds=restaurant.avg_prep_seconds))
        items = [i.model_dump() for i in body.items]
        order = Order(id=new_id("ord"), customer_id=p.id, restaurant_id=restaurant.id, status=S.PLACED.value,
                      payment_status=PaymentStatus.PENDING.value, items=items,
                      total_amount=sum(i["quantity"] * i["price"] for i in items), delivery_lat=lat,
                      delivery_lng=lng, notes=body.notes, version=1, created_at=now, updated_at=now,
                      promised_at=now + timedelta(seconds=eta["eta_seconds"]))
        s.add(order)
        await s.flush()
        events.append(await add_event(s, order, "ORDER_PLACED", {"restaurant_id": restaurant.id}))
        response = order_to_dict(order)
        response["eta_seconds"] = eta["eta_seconds"]
        if idem_key is not None:
            claim.status_code, claim.response = 201, response
        return 201, response, False

    try:
        result = await db.run(_create)
    except IntegrityError:
        # Lost the race on the idempotency key: the winner has committed, replay its response.
        async with db.tx() as s:
            result = await _replay(s)
        if result is None:  # pragma: no cover - defensive
            raise conflict("IDEMPOTENCY_IN_PROGRESS", "A request with this Idempotency-Key is in progress, retry")
        return result
    if not result[2]:
        await publish(events)
    return result


async def change_status(p: Principal, order_id: str, to: str, reason: str | None) -> dict:
    events: list[dict] = []
    side: dict = {}

    async def _tx(s: AsyncSession) -> dict:
        o = await s.get(Order, order_id)
        if o is None:
            raise not_found("order", order_id)
        frm = o.status
        allowed = TRANSITIONS.get(frm, set())

        # -- visibility first (don't leak other people's orders), then the state machine, then the actor --
        if not can_view(p, o) and not (to == "CANCELLED" and p.is_admin):
            raise not_found("order", order_id)
        if to not in allowed:
            raise conflict("INVALID_TRANSITION", f"Cannot move order from {frm} to {to}",
                           {"from": frm, "to": to, "allowed": sorted(allowed)})
        if to == "CANCELLED":
            if not (p.is_admin or (p.role == "customer" and o.customer_id == p.id)
                    or (p.role == "restaurant" and o.restaurant_id == p.id)):
                raise not_found("order", order_id) if not can_view(p, o) else forbidden()
        elif not p.is_admin:
            if not can_view(p, o):
                raise not_found("order", order_id)
            if p.role not in ACTOR_FOR.get(to, set()):
                raise forbidden(f"A {p.role} cannot move an order to {to}")

        if to == "CANCELLED" and p.role not in CANCEL_RULES.get(frm, set()):
            raise conflict("CANCELLATION_NOT_ALLOWED", f"A {p.role} cannot cancel an order that is {frm}",
                           {"from": frm, "allowed_roles": sorted(CANCEL_RULES.get(frm, set()))})
        if to == "ACCEPTED" and settings.require_payment_before_accept and o.payment_status != "PAID":
            raise conflict("PAYMENT_PENDING", "Order cannot be accepted before payment succeeds")
        if to == "PICKED_UP":
            if o.rider_id is None:
                raise conflict("RIDER_NOT_ASSIGNED", "No rider has accepted this order yet")
            if not p.is_admin and o.rider_id != p.id:
                raise forbidden("Only the assigned rider can pick up this order")
        if to == "DELIVERED" and not p.is_admin and o.rider_id != p.id:
            raise forbidden("Only the assigned rider can deliver this order")

        now = utcnow()
        if to == "CANCELLED":
            # Lock order: offers -> order -> rider (same as offer acceptance) to avoid deadlocks.
            await s.execute(update(Offer).where(Offer.order_id == o.id, Offer.status == OfferStatus.PENDING.value)
                            .values(status=OfferStatus.CANCELLED.value, responded_at=now))
        values = {"status": to, "version": Order.version + 1, "updated_at": now, TIMESTAMP_FOR[to]: now}
        if to == "CANCELLED":
            values.update(cancel_reason=reason or "cancelled", cancelled_by=p.role)
        res = await s.execute(update(Order).where(Order.id == o.id, Order.status == frm).values(**values)
                              .returning(Order.version, Order.rider_id))
        row = res.first()
        if row is None:
            raise conflict("CONCURRENT_UPDATE", "The order changed while processing this request; re-read and retry")
        await s.refresh(o)
        if to in ("DELIVERED", "CANCELLED") and o.rider_id:
            await s.execute(update(Rider).where(Rider.id == o.rider_id, Rider.active_orders > 0)
                            .values(active_orders=Rider.active_orders - 1))
            side["release_rider"] = o.rider_id
        events.append(await add_event(s, o, f"ORDER_{to}", {"from": frm, "by": p.role, "reason": reason}))
        return order_to_dict(o)

    result = await db.run(_tx)
    if side.get("release_rider"):
        await rt.store.remove_rider_order(side["release_rider"], order_id)
    if to == "READY" and rt.dispatcher:
        rt.dispatcher.wake()
    if to in ("DELIVERED", "CANCELLED") and rt.dispatcher:
        rt.dispatcher.wake()  # capacity freed / offers withdrawn
    await publish(events)
    return result


async def tracking_view(o: Order, restaurant: Restaurant | None = None, s: AsyncSession | None = None) -> dict:
    """Live view: rider position + ETA. Used by GET /orders/:id, SSE snapshots, and the AI tools."""
    if restaurant is None and s is not None:
        restaurant = await s.get(Restaurant, o.restaurant_id)
    rider_loc = await rt.store.get(o.rider_id) if o.rider_id else None
    surge = rt.dispatcher.surge if rt.dispatcher else 1.0
    eta = estimate_eta(EtaInput(
        status=o.status, now=utcnow(), restaurant_lat=restaurant.lat, restaurant_lng=restaurant.lng,
        delivery_lat=o.delivery_lat, delivery_lng=o.delivery_lng, prep_seconds=restaurant.avg_prep_seconds,
        accepted_at=aware(o.accepted_at), created_at=aware(o.created_at),
        rider_lat=rider_loc["lat"] if rider_loc else None, rider_lng=rider_loc["lng"] if rider_loc else None,
        rider_speed_mps=rider_loc.get("speed") if rider_loc else None, surge=surge))
    rider = None
    if rider_loc:
        age = max(0.0, now_ts() - rider_loc["ts"])
        rider = {"id": o.rider_id, "lat": rider_loc["lat"], "lng": rider_loc["lng"],
                 "last_seen_seconds_ago": round(age, 1), "online": age <= settings.rider_offline_seconds,
                 "speed_mps": round(rider_loc["speed"], 2) if rider_loc.get("speed") else None}
    eta_at = None
    if eta["eta_seconds"] is not None:
        eta_at = iso(utcnow() + timedelta(seconds=eta["eta_seconds"]))
    return {"eta_seconds": eta["eta_seconds"], "eta_at": eta_at, "phase": eta["phase"],
            "eta_components": eta["components"], "rider": rider,
            "restaurant": {"id": restaurant.id, "name": restaurant.name, "lat": restaurant.lat, "lng": restaurant.lng}}


async def order_with_tracking(o: Order, s: AsyncSession) -> dict:
    d = order_to_dict(o)
    t = await tracking_view(o, s=s)
    d.update(eta_seconds=t["eta_seconds"], eta_at=t["eta_at"], tracking=t)
    return d
