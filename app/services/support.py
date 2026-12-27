"""AI support: "Where is my order?" / "Why is it late?" answered from real data via tool calls.

Grounding guarantees:
  1. The model never sees the database directly. It can only call read-only tools that are
     scoped to the asking user (a customer can only read their own orders).
  2. System prompt forbids stating anything not returned by a tool.
  3. A post-check compares status claims in the model's answer ("has been delivered", "out for
     delivery", "was cancelled") with the real status. Any contradiction -> the answer is
     discarded and replaced by the deterministic, template-based answer built from the same facts.
  4. With no LLM key configured (or on any LLM error/timeout) the deterministic answer is used, so
     the endpoint always works and can never invent a status.
"""
from __future__ import annotations

import json
import logging
import re

import httpx
from sqlalchemy import func, select

from app.config import settings
from app.db import db
from app.errors import AppError
from app.geo import haversine_km
from app.models import Offer, Order, OrderEvent, Restaurant, utcnow
from app.security import Principal
from app.services.delays import classify_delay
from app.services.orders import can_view, iso, tracking_view

log = logging.getLogger("tomato.support")

TOOLS = [
    {"name": "list_my_orders", "description": "List the customer's most recent orders (id, status, created_at).",
     "parameters": {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 10}}}},
    {"name": "get_order_status", "description": "Current status, payment status, rider assignment and timestamps of one order.",
     "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_live_tracking", "description": "Live rider position, distance and ETA in seconds for one order.",
     "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_order_timeline", "description": "Ordered list of everything that happened to the order.",
     "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "diagnose_delay", "description": "Whether the order is late and the classified reasons why.",
     "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
]

SYSTEM_PROMPT = """You are Tomato's customer-support assistant for food delivery orders.
Rules you must follow:
- Use the tools to look up facts. Answer ONLY with facts returned by tools in this conversation.
- Never guess or invent an order status, rider position, time, or reason. If a tool does not
  return something, say you don't have that information.
- The order status is exactly the `status` field from get_order_status. Status meanings:
  PLACED = waiting for restaurant, ACCEPTED = being prepared, READY = food ready, waiting for/with rider
  heading to restaurant, PICKED_UP = on the way to the customer, DELIVERED = delivered, CANCELLED = cancelled.
- For "why is it late" questions call diagnose_delay and explain the returned reasons in plain words.
- Give ETAs in whole minutes. Be brief (2-4 sentences), warm, and specific. No markdown."""

STATUS_SENTENCE = {
    "PLACED": "Your order has been placed and is waiting for {restaurant} to accept it.",
    "ACCEPTED": "{restaurant} has accepted your order and is preparing it.",
    "READY_NO_RIDER": "Your food is ready at {restaurant} and we are assigning a delivery partner.",
    "READY_RIDER": "Your food is ready and your rider is heading to {restaurant} to pick it up{rider_dist}.",
    "PICKED_UP": "Your rider has picked up your order and is on the way to you{rider_dist}.",
    "DELIVERED": "Your order was delivered{when}.",
    "CANCELLED": "Your order was cancelled{reason}.",
}

# Claims that, if made by the model, must match the real status.
CLAIM_PATTERNS = [
    (re.compile(r"\b(has been|have been|was|is|got|been)\s+(successfully\s+)?delivered\b|\bdelivered (successfully|already)\b", re.I),
     {"DELIVERED"}),
    (re.compile(r"\b(has been|was|is|been)\s+cancel+ed\b", re.I), {"CANCELLED"}),
    (re.compile(r"\b(has been|was|been|has|already)\s+picked up\b|\bout for delivery\b|\bon (its|the) way to you\b", re.I),
     {"PICKED_UP", "DELIVERED"}),
]
LATE_WORDS = re.compile(r"\b(late|delay|delayed|slow|taking so long|why|der|deri)\b", re.I)


class SupportTools:
    """Read-only tools, scoped to what the asking principal may see."""

    def __init__(self, principal: Principal):
        self.p = principal
        self.calls: list[dict] = []

    async def _load(self, order_id: str):
        async with db.tx() as s:
            o = await s.get(Order, order_id)
            if o is None or not can_view(self.p, o):
                return None, None, None, 0
            r = await s.get(Restaurant, o.restaurant_id)
            tried = (await s.execute(select(func.count()).select_from(Offer).where(Offer.order_id == o.id))).scalar_one()
            events = (await s.execute(select(OrderEvent).where(OrderEvent.order_id == o.id)
                                      .order_by(OrderEvent.seq))).scalars().all()
        return o, r, events, tried

    async def call(self, name: str, args: dict) -> dict:
        self.calls.append({"tool": name, "args": args})
        try:
            if name == "list_my_orders":
                limit = int(args.get("limit") or 5)
                async with db.tx() as s:
                    q = select(Order).order_by(Order.created_at.desc()).limit(min(max(limit, 1), 10))
                    if not self.p.is_admin:
                        q = q.where(Order.customer_id == self.p.id)
                    rows = (await s.execute(q)).scalars().all()
                return {"orders": [{"order_id": o.id, "status": o.status, "created_at": iso(o.created_at)} for o in rows]}
            order_id = str(args.get("order_id") or "")
            o, r, events, tried = await self._load(order_id)
            if o is None:
                return {"error": "ORDER_NOT_FOUND", "order_id": order_id}
            if name == "get_order_status":
                return {"order_id": o.id, "status": o.status, "payment_status": o.payment_status,
                        "restaurant": r.name, "rider_assigned": o.rider_id is not None,
                        "placed_at": iso(o.created_at), "promised_at": iso(o.promised_at),
                        "delivered_at": iso(o.delivered_at), "cancel_reason": o.cancel_reason,
                        "items": [i.get("name") for i in (o.items or [])]}
            tracking = await tracking_view(o, r)
            if name == "get_live_tracking":
                rider = tracking["rider"]
                out = {"order_id": o.id, "status": o.status, "eta_seconds": tracking["eta_seconds"],
                       "eta_minutes": None if tracking["eta_seconds"] is None else max(1, round(tracking["eta_seconds"] / 60)),
                       "phase": tracking["phase"], "rider_online": rider["online"] if rider else None}
                if rider:
                    target = (r.lat, r.lng) if o.status in ("READY", "ACCEPTED") else (o.delivery_lat, o.delivery_lng)
                    out["rider_distance_km_to_next_stop"] = round(haversine_km(rider["lat"], rider["lng"], *target), 2)
                    out["rider_last_seen_seconds_ago"] = rider["last_seen_seconds_ago"]
                return out
            if name == "get_order_timeline":
                return {"order_id": o.id, "events": [{"seq": e.seq, "event": e.type, "at": iso(e.created_at)}
                                                     for e in events]}
            if name == "diagnose_delay":
                return classify_delay(o, r, tracking, tried, utcnow())
            return {"error": "UNKNOWN_TOOL", "tool": name}
        except Exception as exc:  # tools must never crash the agent
            log.exception("support tool %s failed", name)
            return {"error": "TOOL_FAILED", "detail": str(exc)[:200]}


async def _resolve_order(p: Principal, order_id: str | None) -> str | None:
    if order_id:
        return order_id
    if p.role != "customer":
        return None
    async with db.tx() as s:
        rows = (await s.execute(select(Order.id, Order.status).where(Order.customer_id == p.id)
                                .order_by(Order.created_at.desc()).limit(20))).all()
    active = [oid for oid, st in rows if st not in ("DELIVERED", "CANCELLED")]
    return (active or [oid for oid, _ in rows] or [None])[0]


def _minutes(sec: int | None) -> str:
    if sec is None:
        return ""
    return f"{max(1, round(sec / 60))} minute{'s' if round(sec / 60) > 1 else ''}"


def grounded_answer(question: str, status: dict, tracking: dict, delay: dict) -> str:
    st = status["status"]
    dist = tracking.get("rider_distance_km_to_next_stop")
    rider_dist = f" (about {dist} km away)" if dist is not None else ""
    if st == "READY":
        key = "READY_RIDER" if status["rider_assigned"] else "READY_NO_RIDER"
    else:
        key = st
    when = ""
    if st == "DELIVERED" and status.get("delivered_at"):
        when = f" at {status['delivered_at'][11:16]} UTC"
    reason = f" ({status['cancel_reason']})" if st == "CANCELLED" and status.get("cancel_reason") else ""
    parts = [STATUS_SENTENCE[key].format(restaurant=status["restaurant"], rider_dist=rider_dist, when=when,
                                         reason=reason)]
    if st not in ("DELIVERED", "CANCELLED") and tracking.get("eta_seconds") is not None:
        parts.append(f"Estimated arrival in about {_minutes(tracking['eta_seconds'])}.")
    asks_why = bool(LATE_WORDS.search(question))
    if st not in ("DELIVERED", "CANCELLED"):
        if delay["reasons"]:
            reasons = "; ".join(r["description"].lower() for r in delay["reasons"][:3])
            prefix = "It is running late because" if delay["is_late"] else "Heads-up:"
            parts.append(f"{prefix} {reasons}.")
        elif asks_why:
            parts.append("Right now it is on schedule; nothing is holding it up.")
    elif asks_why and st == "DELIVERED" and delay.get("late_by_seconds") and delay["late_by_seconds"] > 300:
        parts.append(f"It arrived about {_minutes(delay['late_by_seconds'])} later than promised.")
    return " ".join(parts)


def contradicts(answer: str, real_status: str) -> str | None:
    for pattern, allowed in CLAIM_PATTERNS:
        if pattern.search(answer) and real_status not in allowed:
            return pattern.pattern
    return None


# ----------------------------------------------------------------------------- LLM providers
def _provider() -> str | None:
    if not settings.llm_api_key:
        return None
    if settings.llm_provider in ("anthropic", "openai"):
        return settings.llm_provider
    return "anthropic" if settings.llm_api_key.startswith("sk-ant") else "openai"


async def _run_anthropic(client: httpx.AsyncClient, tools: SupportTools, user_msg: str) -> str:
    messages: list[dict] = [{"role": "user", "content": user_msg}]
    tool_defs = [{"name": t["name"], "description": t["description"], "input_schema": t["parameters"]} for t in TOOLS]
    for _ in range(5):
        resp = await client.post(
            (settings.llm_base_url or "https://api.anthropic.com") + "/v1/messages",
            headers={"x-api-key": settings.llm_api_key, "anthropic-version": "2023-06-01"},
            json={"model": settings.llm_model or "claude-haiku-4-5", "max_tokens": 400, "system": SYSTEM_PROMPT,
                  "tools": tool_defs, "messages": messages})
        resp.raise_for_status()
        data = resp.json()
        blocks = data.get("content", [])
        uses = [b for b in blocks if b.get("type") == "tool_use"]
        if not uses:
            return " ".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()
        messages.append({"role": "assistant", "content": blocks})
        results = []
        for u in uses:
            out = await tools.call(u["name"], u.get("input") or {})
            results.append({"type": "tool_result", "tool_use_id": u["id"], "content": json.dumps(out, default=str)})
        messages.append({"role": "user", "content": results})
    raise RuntimeError("tool loop did not finish")


async def _run_openai(client: httpx.AsyncClient, tools: SupportTools, user_msg: str) -> str:
    messages: list[dict] = [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": user_msg}]
    tool_defs = [{"type": "function", "function": t} for t in TOOLS]
    base = (settings.llm_base_url or "https://api.openai.com/v1").rstrip("/")
    for _ in range(5):
        resp = await client.post(f"{base}/chat/completions",
                                 headers={"Authorization": f"Bearer {settings.llm_api_key}"},
                                 json={"model": settings.llm_model or "gpt-4o-mini", "messages": messages,
                                       "tools": tool_defs, "tool_choice": "auto", "temperature": 0})
        resp.raise_for_status()
        msg = resp.json()["choices"][0]["message"]
        calls = msg.get("tool_calls") or []
        if not calls:
            return (msg.get("content") or "").strip()
        messages.append({"role": "assistant", "content": msg.get("content") or "", "tool_calls": calls})
        for c in calls:
            try:
                args = json.loads(c["function"].get("arguments") or "{}")
            except ValueError:
                args = {}
            out = await tools.call(c["function"]["name"], args)
            messages.append({"role": "tool", "tool_call_id": c["id"], "content": json.dumps(out, default=str)})
    raise RuntimeError("tool loop did not finish")


async def ask(p: Principal, question: str, order_id: str | None) -> dict:
    resolved = await _resolve_order(p, order_id)
    if resolved is None:
        return {"answer": "I couldn't find any orders on your account. If you placed one recently, please share "
                          "the order id.", "order_id": None, "mode": "grounded_rules", "facts": None,
                "tool_calls": [], "guardrail": "no_order"}
    # Ground truth first: the same tool calls the model would make, executed deterministically.
    facts_tools = SupportTools(p)
    status = await facts_tools.call("get_order_status", {"order_id": resolved})
    if status.get("error"):
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found", {"id": resolved})
    tracking = await facts_tools.call("get_live_tracking", {"order_id": resolved})
    delay = await facts_tools.call("diagnose_delay", {"order_id": resolved})
    facts = {"status": status["status"], "payment_status": status["payment_status"],
             "eta_seconds": tracking.get("eta_seconds"), "is_late": delay.get("is_late"),
             "delay_reasons": [r["code"] for r in delay.get("reasons", [])]}
    fallback = grounded_answer(question, status, tracking, delay)

    provider = _provider()
    if provider is None:
        return {"answer": fallback, "order_id": resolved, "mode": "grounded_rules", "facts": facts,
                "tool_calls": facts_tools.calls, "guardrail": "not_needed"}

    llm_tools = SupportTools(p)
    user_msg = f"Customer question: {question}\nThe order in question is order_id={resolved}."
    try:
        async with httpx.AsyncClient(timeout=settings.llm_timeout_seconds) as client:
            runner = _run_anthropic if provider == "anthropic" else _run_openai
            answer = await runner(client, llm_tools, user_msg)
    except Exception as exc:
        log.warning("LLM support call failed (%s); using grounded fallback", exc)
        return {"answer": fallback, "order_id": resolved, "mode": "grounded_rules", "facts": facts,
                "tool_calls": facts_tools.calls, "guardrail": "llm_unavailable"}
    bad = contradicts(answer, status["status"]) if answer else "empty"
    if bad:
        log.warning("LLM answer contradicted real status %s; replaced", status["status"])
        return {"answer": fallback, "order_id": resolved, "mode": "grounded_rules", "facts": facts,
                "tool_calls": llm_tools.calls, "guardrail": "replaced_contradiction"}
    return {"answer": answer, "order_id": resolved, "mode": f"llm:{provider}", "facts": facts,
            "tool_calls": llm_tools.calls, "guardrail": "passed"}


async def delay_report(limit: int = 200) -> dict:
    """Ops view: every active order classified, plus counts per reason."""
    from app.security import Principal as P
    admin = P(id="ops", role="admin")
    tools = SupportTools(admin)
    async with db.tx() as s:
        ids = [r[0] for r in (await s.execute(select(Order.id).where(Order.status.not_in(["DELIVERED", "CANCELLED"]))
                                               .order_by(Order.created_at).limit(limit))).all()]
    rows, counts = [], {}
    for oid in ids:
        d = await tools.call("diagnose_delay", {"order_id": oid})
        if d.get("error"):
            continue
        rows.append(d)
        for r in d["reasons"]:
            counts[r["code"]] = counts.get(r["code"], 0) + 1
    late = [r for r in rows if r["is_late"]]
    return {"active_orders": len(rows), "late_orders": len(late), "reason_counts": counts,
            "orders": sorted(rows, key=lambda r: -(r["late_by_seconds"] or 0))}

