"""Fast unit tests: no server needed."""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone

import pytest

from app.errors import AppError
from app.geo import EtaInput, estimate_eta, haversine_km
from app.location_store import MemoryLocationStore
from app.services import payments
from app.services.orders import TRANSITIONS
from app.services.support import contradicts, grounded_answer


def test_transition_table_is_exactly_the_spec():
    assert TRANSITIONS == {
        "PLACED": {"ACCEPTED", "CANCELLED"}, "ACCEPTED": {"READY", "CANCELLED"},
        "READY": {"PICKED_UP", "CANCELLED"}, "PICKED_UP": {"DELIVERED"}, "DELIVERED": set(), "CANCELLED": set()}


def test_signature_verification(monkeypatch):
    secret = payments.settings.webhook_secret
    raw = b'{"id":"evt_1","type":"payment.succeeded"}'
    ts = int(time.time())
    good = payments.compute_signature(secret, ts, raw)
    payments.verify(raw, f"t={ts},v1={good}")
    payments.verify(raw, f"t={ts}, v1=deadbeef, v1={good}")  # rotated secrets: any v1 may match
    for header, code in [(None, "MISSING_SIGNATURE"), ("garbage", "INVALID_SIGNATURE"),
                         (f"t={ts},v1={'0' * 64}", "INVALID_SIGNATURE"),
                         (f"t={ts - 10_000},v1={payments.compute_signature(secret, ts - 10_000, raw)}", "SIGNATURE_EXPIRED")]:
        with pytest.raises(AppError) as e:
            payments.verify(raw, header)
        assert e.value.code == code
    with pytest.raises(AppError):
        payments.verify(raw + b" ", f"t={ts},v1={good}")  # one byte changed


def test_guardrail_detects_invented_status():
    assert contradicts("Good news, your order has been delivered!", "PICKED_UP")
    assert contradicts("It is out for delivery now", "ACCEPTED")
    assert contradicts("Your order was cancelled.", "READY")
    assert not contradicts("Your order will be delivered in about 12 minutes.", "PICKED_UP")
    assert not contradicts("Your order has been delivered.", "DELIVERED")
    assert not contradicts("Your rider has picked up your food.", "PICKED_UP")


def test_grounded_answer_uses_only_facts():
    status = {"status": "READY", "restaurant": "Dosa Corner", "rider_assigned": False, "delivered_at": None, "cancel_reason": None}
    delay = {"is_late": True, "reasons": [{"code": "NO_RIDER_AVAILABLE", "description": "Food is ready but no rider has accepted it yet"}]}
    a = grounded_answer("why is it late", status, {"eta_seconds": 900}, delay)
    assert "Dosa Corner" in a and "15 minutes" in a and "no rider" in a
    assert not contradicts(a, "READY")


def test_eta_decreases_as_rider_approaches():
    base = dict(status="PICKED_UP", now=datetime.now(timezone.utc), restaurant_lat=12.97, restaurant_lng=77.59,
                delivery_lat=13.0, delivery_lng=77.62, prep_seconds=600)
    far = estimate_eta(EtaInput(**base, rider_lat=12.97, rider_lng=77.59))["eta_seconds"]
    near = estimate_eta(EtaInput(**base, rider_lat=12.995, rider_lng=77.615))["eta_seconds"]
    assert near < far
    cooking = estimate_eta(EtaInput(**{**base, "status": "ACCEPTED"}, accepted_at=base["now"] - timedelta(seconds=60)))
    assert cooking["components"]["prep_left_s"] == 540
    assert estimate_eta(EtaInput(**{**base, "status": "DELIVERED"}))["eta_seconds"] == 0


def test_memory_location_store_nearest_offline_and_ordering():
    async def run():
        s = MemoryLocationStore()
        now = time.time()
        await s.update("a", 12.970, 77.590, now)
        await s.update("b", 12.980, 77.600, now)
        await s.update("c", 13.200, 77.900, now - 100)   # stale
        res = await s.nearby(12.971, 77.591, 5, 10, online_since=now - 60)
        assert [r for r, _ in res] == ["a", "b"]
        assert await s.update("a", 0, 0, now - 1) is None   # out-of-order ping ignored
        assert (await s.get("a"))["lat"] == 12.970
        gone = await s.sweep_offline(now - 60)
        assert gone == ["c"] and await s.count_online(now - 60) == 2
        await s.update("a", 12.9718, 77.590, now + 10)      # ~200 m in 10 s = 20 m/s
        assert 15 < (await s.get("a"))["speed"] < 25
    asyncio.run(run())


def test_haversine_sanity():
    assert abs(haversine_km(12.9716, 77.5946, 13.1986, 77.7066) - 27.6) < 1.0  # MG Road -> airport
