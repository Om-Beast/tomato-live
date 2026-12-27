"""Integration-test harness: boots the real app (uvicorn subprocess) with short timeouts.

    pytest -q                                  # SQLite + in-memory location store
    TEST_DATABASE_URL=postgresql://postgres@localhost/tomato_test TEST_REDIS_URL=redis://localhost:6379/1 pytest -q
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import httpx
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WEBHOOK_SECRET = "tomato_aiopen_r2_test"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def server():
    port = _free_port()
    tmp = tempfile.mkdtemp()
    db_url = os.getenv("TEST_DATABASE_URL") or f"sqlite+aiosqlite:///{tmp}/test.db"
    env = {**os.environ, "DATABASE_URL": db_url, "WEBHOOK_SECRET": WEBHOOK_SECRET,
           "OFFER_TIMEOUT_SECONDS": "2", "RIDER_OFFLINE_SECONDS": "3", "REASSIGN_AFTER_OFFLINE_SECONDS": "2",
           "DISPATCH_TICK_SECONDS": "0.3", "JWT_SECRET": "test-secret", "LLM_API_KEY": "",
           "RATE_LIMIT_PER_MINUTE": "100000", "LOCATION_PINGS_PER_MINUTE": "100000"}
    if os.getenv("TEST_REDIS_URL"):
        env["REDIS_URL"] = os.environ["TEST_REDIS_URL"]
        import redis
        redis.from_url(env["REDIS_URL"]).flushdb()
    else:
        env.pop("REDIS_URL", None)
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--port", str(port), "--log-level", "warning"],
                            cwd=ROOT, env=env)
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            if httpx.get(base + "/health", timeout=1).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.2)
    else:
        proc.kill()
        raise RuntimeError("server did not start")
    yield {"base": base, "db_url": db_url}
    proc.terminate()
    proc.wait(10)


@pytest.fixture()
def client(server):
    with httpx.Client(base_url=server["base"], timeout=20) as c:
        yield c


def auth(token: str, **extra) -> dict:
    return {"Authorization": f"Bearer {token}", **extra}


@pytest.fixture()
def world(client):
    """Fresh isolated actors far from other tests (each test gets its own patch of the map)."""
    def make(riders=3, restaurants=1, customers=1, capacity=2, spread_km=0.5, lat=None, lng=None):
        lat = lat if lat is not None else 10 + (uuid.uuid4().int % 4000) / 100.0
        lng = lng if lng is not None else 70 + (uuid.uuid4().int % 2000) / 100.0
        r = client.post("/api/test/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                                   "admins": 1, "near": {"lat": lat, "lng": lng},
                                                   "rider_capacity": capacity, "spread_km": spread_km})
        assert r.status_code == 200, r.text
        w = r.json()
        w["center"] = {"lat": lat, "lng": lng}
        return w
    return make


def place_order(client, w, key=None, customer=0, restaurant=0):
    c, res = w["customers"][customer], w["restaurants"][restaurant]
    body = {"restaurant_id": res["id"], "items": [{"name": "Biryani", "quantity": 1, "price": 250}],
            "delivery_location": {"lat": w["center"]["lat"] + 0.01, "lng": w["center"]["lng"] + 0.01}}
    r = client.post("/api/orders", json=body, headers=auth(c["token"], **{"Idempotency-Key": key or str(uuid.uuid4())}))
    assert r.status_code == 201, r.text
    return r.json()


def make_ready(client, w, order_id, restaurant=0):
    tok = w["restaurants"][restaurant]["token"]
    assert client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=auth(tok)).status_code == 200
    assert client.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=auth(tok)).status_code == 200


def wait_for_offer(client, w, order_id, timeout=6.0, exclude=()):
    end = time.time() + timeout
    while time.time() < end:
        for rd in w["riders"]:
            if rd["id"] in exclude:
                continue
            offers = client.get(f"/api/riders/{rd['id']}/offers", headers=auth(rd["token"])).json()["offers"]
            for o in offers:
                if o["order_id"] == order_id:
                    return rd, o
        time.sleep(0.2)
    raise AssertionError(f"no offer for {order_id}")
