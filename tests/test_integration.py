"""End-to-end tests against a running server (see conftest.py). Focus: the race conditions."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from tests.conftest import WEBHOOK_SECRET, auth, make_ready, place_order, wait_for_offer


def ping_all(client, w):
    for rd in w["riders"]:
        loc = rd["location"]
        r = client.post(f"/api/riders/{rd['id']}/location", json={"lat": loc["lat"], "lng": loc["lng"]},
                        headers=auth(rd["token"]))
        assert r.status_code == 200, r.text


def parallel(n, fn):
    with ThreadPoolExecutor(max_workers=n) as ex:
        return list(ex.map(lambda i: fn(i), range(n)))


def signed(payload: dict, ts: int | None = None, secret: str = WEBHOOK_SECRET):
    raw = json.dumps(payload).encode()
    ts = int(time.time()) if ts is None else ts
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, {"X-Signature": f"t={ts},v1={sig}", "Content-Type": "application/json"}


# ---------------------------------------------------------------- auth, validation, error format
def test_auth_and_error_envelope(client, world):
    r = client.get("/api/orders")
    assert r.status_code == 401 and r.json()["error"]["code"] == "UNAUTHORIZED"
    r = client.get("/api/orders", headers=auth("not-a-jwt"))
    assert r.status_code == 401 and r.json()["error"]["code"] == "INVALID_TOKEN"
    w = world()
    r = client.post("/api/orders", json={"items": "nope"}, headers=auth(w["customers"][0]["token"], **{"Idempotency-Key": "x"}))
    body = r.json()
    assert r.status_code == 400 and body["error"]["code"] == "VALIDATION_ERROR"
    assert {d["field"] for d in body["error"]["details"]} >= {"restaurant_id", "items"}
    assert body["error"]["request_id"]
    # a rider cannot place orders; a customer cannot read another customer's order
    r = client.post("/api/orders", json={"restaurant_id": w["restaurants"][0]["id"]},
                    headers=auth(w["riders"][0]["token"], **{"Idempotency-Key": "y"}))
    assert r.status_code == 403
    o = place_order(client, w)
    other = world()
    assert client.get(f"/api/orders/{o['id']}", headers=auth(other["customers"][0]["token"])).status_code == 404
    # register + login
    email = f"u{uuid.uuid4().hex[:8]}@example.com"
    r = client.post("/api/auth/register", json={"name": "A", "email": email, "password": "password123", "role": "customer"})
    assert r.status_code == 201
    assert client.post("/api/auth/login", json={"email": email, "password": "wrong-pass"}).status_code == 401
    tok = client.post("/api/auth/login", json={"email": email, "password": "password123"}).json()["token"]
    assert client.get("/api/auth/me", headers=auth(tok)).json()["role"] == "customer"


# ---------------------------------------------------------------- idempotency
def test_idempotent_order_creation_under_concurrency(client, world):
    w = world()
    key = str(uuid.uuid4())
    results = parallel(20, lambda _: place_order(client, w, key=key))
    assert len({r["id"] for r in results}) == 1, "same Idempotency-Key must yield exactly one order"
    orders = client.get("/api/orders", headers=auth(w["customers"][0]["token"])).json()["orders"]
    assert len(orders) == 1
    # same key, different body -> rejected
    r = client.post("/api/orders", json={"restaurant_id": w["restaurants"][0]["id"], "delivery_location": {"lat": 1, "lng": 1}},
                    headers=auth(w["customers"][0]["token"], **{"Idempotency-Key": key}))
    assert r.status_code == 409 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"
    # missing key -> 400
    r = client.post("/api/orders", json={"restaurant_id": w["restaurants"][0]["id"]}, headers=auth(w["customers"][0]["token"]))
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"


# ---------------------------------------------------------------- state machine
def test_state_machine_rejects_illegal_transitions(client, world):
    w = world()
    o = place_order(client, w)
    res, cus, rider = w["restaurants"][0]["token"], w["customers"][0]["token"], w["riders"][0]["token"]

    def move(tok, status):
        return client.post(f"/api/orders/{o['id']}/status", json={"status": status}, headers=auth(tok))

    assert move(res, "READY").json()["error"]["code"] == "INVALID_TRANSITION"      # skip ACCEPTED
    assert move(res, "DELIVERED").json()["error"]["code"] == "INVALID_TRANSITION"  # not reachable
    assert move(cus, "ACCEPTED").status_code == 403                                 # customers can't accept
    assert move(res, "PLACED").json()["error"]["code"] == "INVALID_TRANSITION"
    # concurrent duplicate transition: exactly one wins
    codes = parallel(10, lambda _: move(res, "ACCEPTED").status_code)
    assert codes.count(200) == 1 and all(c == 409 for c in codes if c != 200)
    assert move(cus, "CANCELLED").json()["error"]["code"] == "CANCELLATION_NOT_ALLOWED"  # cooking already
    assert move(res, "READY").status_code == 200
    assert move(rider, "PICKED_UP").status_code in (403, 404, 409)                  # not the assigned rider
    assert move(res, "CANCELLED").status_code == 200
    assert move(res, "ACCEPTED").json()["error"]["code"] == "INVALID_TRANSITION"    # terminal


def test_customer_can_cancel_only_while_placed(client, world):
    w = world()
    o = place_order(client, w)
    r = client.post(f"/api/orders/{o['id']}/status", json={"status": "cancelled", "reason": "changed mind"},
                    headers=auth(w["customers"][0]["token"]))
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED" and r.json()["cancelled_by"] == "customer"


# ---------------------------------------------------------------- dispatch: the races
def test_full_flow_nearest_rider_and_event_order(client, world):
    w = world(riders=3, spread_km=2.0)
    ping_all(client, w)
    o = place_order(client, w)
    make_ready(client, w, o["id"])
    rider, offer = wait_for_offer(client, w, o["id"])
    # nearest online rider to the restaurant gets the first offer
    from app.geo import haversine_km
    rest = w["restaurants"][0]["location"]
    dists = {rd["id"]: haversine_km(rest["lat"], rest["lng"], rd["location"]["lat"], rd["location"]["lng"]) for rd in w["riders"]}
    assert rider["id"] == min(dists, key=dists.get)
    r = client.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept", headers=auth(rider["token"]))
    assert r.status_code == 200 and r.json()["order"]["rider_id"] == rider["id"]
    for st in ("PICKED_UP", "DELIVERED"):
        assert client.post(f"/api/orders/{o['id']}/status", json={"status": st}, headers=auth(rider["token"])).status_code == 200
    ev = client.get(f"/api/orders/{o['id']}/events", headers=auth(w["customers"][0]["token"])).json()["events"]
    assert [e["event"] for e in ev] == ["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_READY", "RIDER_ASSIGNED",
                                        "ORDER_PICKED_UP", "ORDER_DELIVERED"]
    assert [e["seq"] for e in ev] == sorted(e["seq"] for e in ev)
    rinfo = client.get(f"/api/riders/{rider['id']}", headers=auth(rider["token"])).json()
    assert rinfo["active_orders"] == 0


def test_accept_storm_single_winner(client, world):
    w = world(riders=1)
    ping_all(client, w)
    o = place_order(client, w)
    make_ready(client, w, o["id"])
    rider, offer = wait_for_offer(client, w, o["id"])
    res = parallel(30, lambda _: client.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                                             headers=auth(rider["token"])))
    fresh = [r for r in res if r.status_code == 200 and not r.json().get("idempotent_replay")]
    assert len(fresh) == 1, [r.text for r in res]
    assert all(r.status_code in (200, 409) for r in res)
    rinfo = client.get(f"/api/riders/{rider['id']}", headers=auth(rider["token"])).json()
    assert rinfo["active_orders"] == 1


def test_offer_timeout_moves_to_next_rider_and_late_accept_is_rejected(client, world):
    w = world(riders=2, spread_km=1.0)
    ping_all(client, w)
    o = place_order(client, w)
    make_ready(client, w, o["id"])
    first, offer1 = wait_for_offer(client, w, o["id"])
    time.sleep(2.6)                    # OFFER_TIMEOUT_SECONDS=2 in tests
    ping_all(client, w)
    late = client.post(f"/api/riders/{first['id']}/offers/{offer1['offer_id']}/accept", headers=auth(first["token"]))
    assert late.status_code == 409 and late.json()["error"]["code"] in ("OFFER_EXPIRED", "OFFER_NOT_PENDING")
    second, offer2 = wait_for_offer(client, w, o["id"], exclude={first["id"]})
    assert second["id"] != first["id"]
    assert client.post(f"/api/riders/{second['id']}/offers/{offer2['offer_id']}/accept",
                       headers=auth(second["token"])).status_code == 200
    order = client.get(f"/api/orders/{o['id']}", headers=auth(w["customers"][0]["token"])).json()
    assert order["rider_id"] == second["id"]


def test_reject_moves_to_next_rider_immediately(client, world):
    w = world(riders=2, spread_km=1.0)
    ping_all(client, w)
    o = place_order(client, w)
    make_ready(client, w, o["id"])
    first, offer1 = wait_for_offer(client, w, o["id"])
    assert client.post(f"/api/riders/{first['id']}/offers/{offer1['offer_id']}/reject",
                       headers=auth(first["token"])).status_code == 200
    second, _ = wait_for_offer(client, w, o["id"], timeout=1.5, exclude={first["id"]})
    assert second["id"] != first["id"]


def test_rider_capacity_is_never_exceeded(client, world):
    """3 orders, 1 rider with capacity 2: the third must wait."""
    w = world(riders=1, capacity=2)
    ping_all(client, w)
    rider = w["riders"][0]
    ids = [place_order(client, w)["id"] for _ in range(3)]
    for oid in ids:
        make_ready(client, w, oid)
    accepted = 0
    end = time.time() + 5
    while time.time() < end:
        ping_all(client, w)
        offers = client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])).json()["offers"]
        assert len(offers) <= 2
        for of in offers:
            r = client.post(f"/api/riders/{rider['id']}/offers/{of['offer_id']}/accept", headers=auth(rider["token"]))
            if r.status_code == 200 and not r.json().get("idempotent_replay"):
                accepted += 1
        time.sleep(0.3)
    info = client.get(f"/api/riders/{rider['id']}", headers=auth(rider["token"])).json()
    assert accepted == 2 and info["active_orders"] == 2


@pytest.mark.skipif(not os.getenv("TEST_DATABASE_URL", "").startswith("postgres"), reason="needs Postgres")
def test_db_level_guarantee_capacity_race(client, world, server):
    """Bypass the dispatcher: insert 2 offers for 2 different orders for a capacity-1 rider and
    fire both accepts at the same instant. The database must let exactly one through."""
    import asyncio
    from datetime import datetime, timedelta, timezone

    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy import text

    from app.db import _normalise_url

    w = world(riders=1, capacity=1)
    rider = w["riders"][0]
    oids = [place_order(client, w)["id"] for _ in range(2)]
    url, args = _normalise_url(server["db_url"])

    async def seed():
        eng = create_async_engine(url, connect_args=args)
        async with eng.begin() as c:
            for oid in oids:
                await c.execute(text("UPDATE orders SET status='READY' WHERE id=:id"), {"id": oid})
                await c.execute(text("INSERT INTO offers (id, order_id, rider_id, status, created_at, expires_at) "
                                     "VALUES (:i, :o, :r, 'PENDING', now(), :e)"),
                                {"i": "ofr_t" + oid[-10:], "o": oid, "r": rider["id"],
                                 "e": datetime.now(timezone.utc) + timedelta(seconds=30)})
        await eng.dispose()
    asyncio.run(seed())
    barrier = threading.Barrier(2)

    def go(i):
        barrier.wait()
        return httpx.post(f"{server['base']}/api/riders/{rider['id']}/offers/ofr_t{oids[i][-10:]}/accept",
                          headers=auth(rider["token"]), timeout=10)
    res = parallel(2, go)
    codes = sorted(r.status_code for r in res)
    assert codes == [200, 409], [r.text for r in res]
    assert [r for r in res if r.status_code == 409][0].json()["error"]["code"] == "RIDER_AT_CAPACITY"


def test_integrity_endpoint_is_clean(client, world):
    w = world()
    r = client.get("/api/admin/integrity", headers=auth(w["admins"][0]["token"]))
    assert r.status_code == 200 and r.json()["ok"] is True
    assert client.get("/api/admin/integrity", headers=auth(w["customers"][0]["token"])).status_code == 403


# ---------------------------------------------------------------- location store
def test_offline_riders_are_not_offered_and_come_back(client, world):
    w = world(riders=1)
    rider = w["riders"][0]
    time.sleep(3.5)                       # RIDER_OFFLINE_SECONDS=3: silent rider is offline
    o = place_order(client, w)
    make_ready(client, w, o["id"])
    time.sleep(1.0)
    assert client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])).json()["offers"] == []
    info = client.get(f"/api/riders/{rider['id']}", headers=auth(rider["token"])).json()
    assert info["online"] is False
    ping_all(client, w)                   # back online -> gets the waiting order
    got, _ = wait_for_offer(client, w, o["id"], timeout=3)
    assert got["id"] == rider["id"]


def test_out_of_order_ping_is_ignored(client, world):
    w = world(riders=1)
    rd = w["riders"][0]
    now = time.time()
    assert client.post(f"/api/riders/{rd['id']}/location", json={"lat": 12.0, "lng": 77.0, "ts": now},
                       headers=auth(rd["token"])).json()["accepted"] is True
    r = client.post(f"/api/riders/{rd['id']}/location", json={"lat": 13.0, "lng": 78.0, "ts": now - 2},
                    headers=auth(rd["token"])).json()
    assert r["accepted"] is False and r["reason"] == "OUT_OF_ORDER_PING"
    loc = client.get(f"/api/riders/{rd['id']}", headers=auth(rd["token"])).json()["location"]
    assert loc["lat"] == 12.0
    # riders can only report their own position; bad coordinates are rejected
    other = w["riders"][0]["id"]
    assert client.post(f"/api/riders/{other}/location", json={"lat": 1, "lng": 1},
                       headers=auth(w["customers"][0]["token"])).status_code == 403
    assert client.post(f"/api/riders/{rd['id']}/location", json={"lat": 200, "lng": 1},
                       headers=auth(rd["token"])).status_code == 400


# ---------------------------------------------------------------- payments
def test_webhook_forged_replayed_duplicate(client, world):
    w = world()
    o = place_order(client, w)
    ev = {"id": "evt_" + uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 250}}
    raw, h = signed(ev)
    assert client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json"}).status_code == 401
    forged_raw, forged_h = signed(ev, secret="attacker-secret")
    assert client.post("/api/payments/webhook", content=forged_raw, headers=forged_h).json()["error"]["code"] == "INVALID_SIGNATURE"
    tampered = raw.replace(b"250", b"1")
    assert client.post("/api/payments/webhook", content=tampered, headers=h).status_code == 401
    old_raw, old_h = signed(ev, ts=int(time.time()) - 3600)
    r = client.post("/api/payments/webhook", content=old_raw, headers=old_h)
    assert r.status_code == 401 and r.json()["error"]["code"] == "SIGNATURE_EXPIRED"
    # valid -> processed once; concurrent duplicate deliveries do nothing
    res = parallel(8, lambda _: client.post("/api/payments/webhook", content=raw, headers=h))
    assert all(r.status_code == 200 for r in res)
    assert sum(1 for r in res if r.json().get("outcome") == "order_marked_paid") == 1
    order = client.get(f"/api/orders/{o['id']}", headers=auth(w["customers"][0]["token"])).json()
    assert order["payment_status"] == "PAID"
    events = client.get(f"/api/orders/{o['id']}/events", headers=auth(w["customers"][0]["token"])).json()["events"]
    assert [e["event"] for e in events].count("PAYMENT_SUCCEEDED") == 1
    # a later "failed" event can't flip a paid order
    raw2, h2 = signed({"id": "evt_" + uuid.uuid4().hex, "type": "payment.failed", "data": {"order_id": o["id"]}})
    client.post("/api/payments/webhook", content=raw2, headers=h2)
    assert client.get(f"/api/orders/{o['id']}", headers=auth(w["customers"][0]["token"])).json()["payment_status"] == "PAID"


# ---------------------------------------------------------------- real-time tracking
def test_sse_stream_delivers_ordered_events_and_replays(client, world, server):
    w = world(riders=1)
    ping_all(client, w)
    o = place_order(client, w)
    cus = w["customers"][0]["token"]
    received: list[tuple[str, dict]] = []

    def listen():
        with httpx.stream("GET", f"{server['base']}/api/orders/{o['id']}/track", headers=auth(cus), timeout=30) as r:
            assert r.status_code == 200
            ev, data = None, None
            for line in r.iter_lines():
                if line.startswith("event:"):
                    ev = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1])
                elif line == "" and ev:
                    received.append((ev, data))
                    ev = None
                    if data.get("status") in ("DELIVERED", "CANCELLED") and data.get("type") == "order_event":
                        return
    t = threading.Thread(target=listen, daemon=True)
    t.start()
    time.sleep(0.5)
    make_ready(client, w, o["id"])
    rider, offer = wait_for_offer(client, w, o["id"])
    client.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept", headers=auth(rider["token"]))
    client.post(f"/api/riders/{rider['id']}/location", json={"lat": rider["location"]["lat"] + 0.001,
                                                             "lng": rider["location"]["lng"]}, headers=auth(rider["token"]))
    client.post(f"/api/orders/{o['id']}/status", json={"status": "PICKED_UP"}, headers=auth(rider["token"]))
    client.post(f"/api/orders/{o['id']}/status", json={"status": "DELIVERED"}, headers=auth(rider["token"]))
    t.join(10)
    kinds = [k for k, _ in received]
    assert kinds[0] == "snapshot"
    assert "location" in kinds
    loc = next(d for k, d in received if k == "location")
    assert loc["eta_seconds"] > 0 and loc["rider_id"] == rider["id"]
    seqs = [d["seq"] for k, d in received if k == "status"]
    assert seqs == sorted(seqs) and len(seqs) == len(set(seqs)) and len(seqs) >= 4
    # reconnect with Last-Event-ID replays only what was missed
    with httpx.stream("GET", f"{server['base']}/api/orders/{o['id']}/track",
                      headers=auth(cus, **{"Last-Event-ID": str(seqs[0])}), timeout=10) as r:
        replay = [json.loads(l[5:]) for l in r.iter_lines() if l.startswith("data:")]
    assert [d["seq"] for d in replay] == seqs[1:]


# ---------------------------------------------------------------- AI support
def test_support_answers_are_grounded(client, world):
    w = world(riders=1)
    o = place_order(client, w)
    cus = w["customers"][0]["token"]
    r = client.post("/api/support/ask", json={"order_id": o["id"], "question": "Where is my order?"}, headers=auth(cus))
    body = r.json()
    assert r.status_code == 200 and body["facts"]["status"] == "PLACED"
    assert "delivered" not in body["answer"].lower() and "picked up" not in body["answer"].lower()
    assert any(c["tool"] == "get_order_status" for c in body["tool_calls"])
    # other customers' orders are invisible to the agent
    other = world()
    r = client.post("/api/support/ask", json={"order_id": o["id"], "question": "where?"},
                    headers=auth(other["customers"][0]["token"]))
    assert r.status_code == 404
    # no order id -> latest order is used
    r = client.post("/api/support/ask", json={"question": "why is it late?"}, headers=auth(cus))
    assert r.json()["order_id"] == o["id"]
