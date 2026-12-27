"""Payment webhook: signature verification, replay protection, idempotent processing.

Header format (Stripe-style):  X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>

Defence layers:
  * HMAC over the *raw* bytes (never a re-serialised JSON) compared in constant time  -> forged = 401
  * timestamp must be within WEBHOOK_TOLERANCE_SECONDS of server time                -> replayed later = 401
  * event id is the PRIMARY KEY of payment_events                                    -> duplicate delivery is a no-op
  * order update is a compare-and-set on payment_status, so it can't flip PAID back to FAILED
"""
from __future__ import annotations

import hashlib
import hmac
import json
import time

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import db
from app.errors import AppError
from app.models import Order, PaymentEvent, PaymentStatus, utcnow
from app.services.orders import add_event, publish


def parse_signature_header(header: str | None) -> tuple[int, list[str]]:
    if not header:
        raise AppError(401, "MISSING_SIGNATURE", "X-Signature header is required")
    ts: int | None = None
    sigs: list[str] = []
    for part in header.split(","):
        k, _, v = part.strip().partition("=")
        if k == "t":
            try:
                ts = int(v)
            except ValueError:
                raise AppError(401, "INVALID_SIGNATURE", "Signature timestamp is not an integer")
        elif k == "v1" and v:
            sigs.append(v.strip().lower())
    if ts is None or not sigs:
        raise AppError(401, "INVALID_SIGNATURE", "X-Signature must look like t=<unix>,v1=<hex>")
    return ts, sigs


def compute_signature(secret: str, ts: int, raw_body: bytes) -> str:
    return hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()


def verify(raw_body: bytes, header: str | None, now: float | None = None) -> None:
    ts, sigs = parse_signature_header(header)
    expected = compute_signature(settings.webhook_secret, ts, raw_body)
    if not any(hmac.compare_digest(expected, s) for s in sigs):
        raise AppError(401, "INVALID_SIGNATURE", "Webhook signature does not match")
    now = time.time() if now is None else now
    if abs(now - ts) > settings.webhook_tolerance_seconds:
        raise AppError(401, "SIGNATURE_EXPIRED",
                       f"Webhook timestamp is outside the {settings.webhook_tolerance_seconds}s tolerance (possible replay)")


def _extract(payload: dict) -> tuple[str, str, str | None, float | None]:
    event_id = payload.get("id")
    etype = payload.get("type")
    if not isinstance(event_id, str) or not event_id or not isinstance(etype, str):
        raise AppError(400, "VALIDATION_ERROR", "Webhook body needs string fields 'id' and 'type'")
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    obj = data.get("object") if isinstance(data.get("object"), dict) else {}
    order_id = data.get("order_id") or obj.get("order_id") or payload.get("order_id")
    amount = data.get("amount", obj.get("amount", payload.get("amount")))
    try:
        amount = float(amount) if amount is not None else None
    except (TypeError, ValueError):
        amount = None
    return event_id, etype, (str(order_id) if order_id else None), amount


SUCCESS_TYPES = {"payment.succeeded", "payment_succeeded", "payment.success", "payment.captured", "charge.succeeded"}
FAILURE_TYPES = {"payment.failed", "payment_failed", "payment.failure", "charge.failed"}


async def handle_webhook(raw_body: bytes, signature: str | None) -> dict:
    verify(raw_body, signature)
    try:
        payload = json.loads(raw_body)
    except (ValueError, UnicodeDecodeError):
        raise AppError(400, "INVALID_JSON", "Webhook body is not valid JSON")
    if not isinstance(payload, dict):
        raise AppError(400, "INVALID_JSON", "Webhook body must be a JSON object")
    event_id, etype, order_id, amount = _extract(payload)
    events: list[dict] = []

    async def _tx(s: AsyncSession) -> dict:
        record = PaymentEvent(id=event_id, type=etype, order_id=order_id, amount=amount, outcome="received")
        s.add(record)
        await s.flush()  # PK violation here == we've already processed this event id
        if etype not in SUCCESS_TYPES | FAILURE_TYPES:
            record.outcome = "ignored_unknown_type"
            return {"received": True, "event_id": event_id, "outcome": record.outcome}
        order = await s.get(Order, order_id) if order_id else None
        if order is None:
            record.outcome = "ignored_unknown_order"
            return {"received": True, "event_id": event_id, "outcome": record.outcome}
        now = utcnow()
        if etype in SUCCESS_TYPES:
            res = await s.execute(update(Order).where(Order.id == order.id,
                                                      Order.payment_status != PaymentStatus.PAID.value)
                                  .values(payment_status=PaymentStatus.PAID.value, paid_at=now, updated_at=now,
                                          version=Order.version + 1).returning(Order.id))
            changed = res.first() is not None
            record.outcome = "order_marked_paid" if changed else "already_paid"
            etag = "PAYMENT_SUCCEEDED"
        else:
            res = await s.execute(update(Order).where(Order.id == order.id,
                                                      Order.payment_status == PaymentStatus.PENDING.value)
                                  .values(payment_status=PaymentStatus.FAILED.value, updated_at=now,
                                          version=Order.version + 1).returning(Order.id))
            changed = res.first() is not None
            record.outcome = "order_marked_failed" if changed else "ignored_not_pending"
            etag = "PAYMENT_FAILED"
        if changed:
            await s.refresh(order)
            events.append(await add_event(s, order, etag, {"payment_event_id": event_id, "amount": amount}))
        return {"received": True, "event_id": event_id, "order_id": order.id, "outcome": record.outcome,
                "payment_status": order.payment_status}

    try:
        result = await db.run(_tx)
    except IntegrityError:
        return {"received": True, "event_id": event_id, "duplicate": True,
                "outcome": "duplicate_ignored"}
    await publish(events)
    return result
