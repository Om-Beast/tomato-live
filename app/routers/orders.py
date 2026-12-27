from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select

from app.db import db
from app.models import Order, OrderEvent
from app.runtime import rt
from app.schemas import CreateOrderRequest, StatusChangeRequest
from app.security import Principal, current_principal
from app.services import orders as svc

router = APIRouter(prefix="/api/orders", tags=["orders"])
TERMINAL = {"DELIVERED", "CANCELLED"}


@router.post("", status_code=201, summary="Place an order (requires Idempotency-Key header)")
async def create_order(body: CreateOrderRequest, p: Principal = Depends(current_principal),
                       idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    """Retrying with the same Idempotency-Key returns the original order (header
    `Idempotent-Replayed: true`) instead of creating a duplicate. Re-using a key with a
    different body is rejected with 409 IDEMPOTENCY_KEY_REUSED."""
    code, payload, replayed = await svc.create_order(p, body, idempotency_key)
    return JSONResponse(payload, status_code=code,
                        headers={"Idempotent-Replayed": "true" if replayed else "false", "Location": f"/api/orders/{payload['id']}"})


@router.get("", summary="List orders visible to the caller")
async def list_orders(p: Principal = Depends(current_principal), status: str | None = None,
                      limit: int = Query(default=50, ge=1, le=200)):
    async with db.tx() as s:
        q = select(Order).order_by(Order.created_at.desc()).limit(limit)
        if p.role == "customer":
            q = q.where(Order.customer_id == p.id)
        elif p.role == "restaurant":
            q = q.where(Order.restaurant_id == p.id)
        elif p.role == "rider":
            q = q.where(Order.rider_id == p.id)
        if status:
            q = q.where(Order.status == status.upper())
        rows = (await s.execute(q)).scalars().all()
    return {"orders": [svc.order_to_dict(o) for o in rows]}


@router.get("/{order_id}", summary="Order with live tracking (rider position + ETA)")
async def get_order(order_id: str, p: Principal = Depends(current_principal)):
    async with db.tx() as s:
        o = await svc.get_order_for(p, order_id, s)
        return await svc.order_with_tracking(o, s)


@router.post("/{order_id}/status", summary="Move the order through its state machine")
async def change_status(order_id: str, body: StatusChangeRequest, p: Principal = Depends(current_principal)):
    """Restaurant: ACCEPTED, READY. Assigned rider: PICKED_UP, DELIVERED. CANCELLED: customer while
    PLACED; restaurant until READY; admin until picked up. Illegal moves -> 409 INVALID_TRANSITION."""
    return await svc.change_status(p, order_id, body.status, body.reason)


@router.get("/{order_id}/events", summary="Durable, ordered event log of the order")
async def order_events(order_id: str, p: Principal = Depends(current_principal), after: int = 0):
    async with db.tx() as s:
        await svc.get_order_for(p, order_id, s)
        rows = (await s.execute(select(OrderEvent).where(OrderEvent.order_id == order_id, OrderEvent.seq > after)
                                .order_by(OrderEvent.seq))).scalars().all()
    return {"order_id": order_id,
            "events": [{"seq": e.seq, "event": e.type, "data": e.data, "at": svc.iso(e.created_at)} for e in rows]}


def _sse(event: str, data: dict, event_id: int | None = None) -> str:
    head = f"event: {event}\n" + (f"id: {event_id}\n" if event_id is not None else "")
    return head + f"data: {json.dumps(data, default=str)}\n\n"


@router.get("/{order_id}/track", summary="Live tracking stream (Server-Sent Events)",
            response_class=StreamingResponse,
            responses={200: {"content": {"text/event-stream": {}},
                             "description": "events: snapshot, status, location, rider_offline"}})
async def track(order_id: str, request: Request, p: Principal = Depends(current_principal),
                last_event_id: str | None = Header(default=None, alias="Last-Event-ID")):
    """Auth with `Authorization: Bearer` or `?token=` (browsers' EventSource can't send headers).

    * `snapshot` – full order + tracking, sent first
    * `status`   – durable order events with `id: <seq>`; reconnect with `Last-Event-ID` to replay missed ones
    * `location` – rider position + recomputed ETA on every rider ping (~5 s)
    * `rider_offline` – rider app went silent
    The stream closes after DELIVERED / CANCELLED."""
    async with db.tx() as s:
        o = await svc.get_order_for(p, order_id, s)
        snapshot = await svc.order_with_tracking(o, s)
    try:
        cursor = int(last_event_id) if last_event_id else None
    except ValueError:
        cursor = None
    queue = rt.bus.subscribe(order_id)  # subscribe BEFORE reading the backlog so nothing is lost

    async def gen():
        nonlocal cursor
        try:
            yield "retry: 3000\n\n"
            if cursor is None:
                yield _sse("snapshot", snapshot, snapshot["version"])
                cursor = snapshot["version"]
                if snapshot["status"] in TERMINAL:
                    return
            else:
                async with db.tx() as s2:
                    missed = (await s2.execute(select(OrderEvent).where(OrderEvent.order_id == order_id,
                                                                        OrderEvent.seq > cursor)
                                               .order_by(OrderEvent.seq))).scalars().all()
                for e in missed:
                    yield _sse("status", {"type": "order_event", "event": e.type, "seq": e.seq, "order_id": order_id,
                                          "data": e.data, "at": svc.iso(e.created_at), "replayed": True}, e.seq)
                    cursor = e.seq
                if snapshot["status"] in TERMINAL:
                    return
            while True:
                if await request.is_disconnected():
                    return
                try:
                    ev = await asyncio.wait_for(queue.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                if ev.get("type") == "order_event":
                    if ev["seq"] <= cursor:
                        continue  # already delivered via snapshot/backlog
                    cursor = ev["seq"]
                    yield _sse("status", ev, ev["seq"])
                    if ev.get("status") in TERMINAL:
                        return
                elif ev.get("type") == "rider_location":
                    yield _sse("location", ev)
                else:
                    yield _sse(ev.get("type", "message"), ev)
        finally:
            rt.bus.unsubscribe(order_id, queue)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})
