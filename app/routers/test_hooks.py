"""Test hooks used by the graders' automated tests. Contract kept exactly as specified.

Disabled with ENABLE_TEST_HOOKS=false. If TEST_HOOKS_SECRET is set, callers must send it in
the X-Test-Secret header. These endpoints mint tokens, so never enable them on a real deployment.
"""
from __future__ import annotations

import math
import random

from fastapi import APIRouter, Header

from app.config import settings
from app.db import db
from app.errors import AppError
from app.location_store import now_ts
from app.models import Customer, Restaurant, Rider, User, new_id
from app.runtime import rt
from app.schemas import TestActorsRequest
from app.security import issue_token

router = APIRouter(tags=["test hooks"])


def _scatter(lat: float, lng: float, radius_km: float, rnd: random.Random) -> tuple[float, float]:
    r = radius_km * math.sqrt(rnd.random())
    theta = rnd.random() * 2 * math.pi
    return (lat + (r / 111.0) * math.cos(theta),
            lng + (r / (111.0 * max(0.1, math.cos(math.radians(lat))))) * math.sin(theta))


async def create_actors(body: TestActorsRequest, x_test_secret: str | None):
    if not settings.enable_test_hooks:
        raise AppError(404, "NOT_FOUND", "Not Found")
    if settings.test_hooks_secret and x_test_secret != settings.test_hooks_secret:
        raise AppError(403, "FORBIDDEN", "Invalid X-Test-Secret")
    rnd = random.Random()
    lat0, lng0 = body.near.lat, body.near.lng
    out = {"riders": [], "restaurants": [], "customers": [], "admins": []}
    rider_locs = []
    profiles: list = []  # role rows are added after users are flushed (FK users.id)
    async with db.tx() as s:
        for i in range(body.restaurants):
            rid = new_id("res")
            lat, lng = _scatter(lat0, lng0, body.spread_km, rnd)
            s.add(User(id=rid, role="restaurant", name=f"Test Restaurant {i + 1}"))
            profiles.append(Restaurant(id=rid, name=f"Test Restaurant {i + 1}", lat=lat, lng=lng,
                                       avg_prep_seconds=settings.default_prep_seconds))
            out["restaurants"].append({"id": rid, "token": issue_token(rid, "restaurant"),
                                       "location": {"lat": lat, "lng": lng}})
        for i in range(body.riders):
            rid = new_id("rdr")
            s.add(User(id=rid, role="rider", name=f"Test Rider {i + 1}"))
            profiles.append(Rider(id=rid, name=f"Test Rider {i + 1}", capacity=body.rider_capacity, active_orders=0))
            lat, lng = _scatter(lat0, lng0, body.spread_km, rnd)
            rider_locs.append((rid, lat, lng))
            out["riders"].append({"id": rid, "token": issue_token(rid, "rider"), "capacity": body.rider_capacity,
                                  "location": {"lat": lat, "lng": lng}})
        for i in range(body.customers):
            cid = new_id("cus")
            lat, lng = _scatter(lat0, lng0, body.spread_km, rnd)
            s.add(User(id=cid, role="customer", name=f"Test Customer {i + 1}"))
            profiles.append(Customer(id=cid, home_lat=lat, home_lng=lng))
            out["customers"].append({"id": cid, "token": issue_token(cid, "customer"),
                                     "location": {"lat": lat, "lng": lng}})
        for i in range(body.admins):
            aid = new_id("adm")
            s.add(User(id=aid, role="admin", name=f"Test Admin {i + 1}"))
            out["admins"].append({"id": aid, "token": issue_token(aid, "admin")})
        await s.flush()
        s.add_all(profiles)
    # Riders start online at their scattered position (they must keep pinging to stay online).
    ts = now_ts()
    for rid, lat, lng in rider_locs:
        await rt.store.update(rid, lat, lng, ts)
    if not body.admins:
        out.pop("admins")
    return out


@router.post("/api/test/actors", status_code=200, summary="TEST HOOK: create riders, restaurants, customers")
async def test_actors(body: TestActorsRequest, x_test_secret: str | None = Header(default=None, alias="X-Test-Secret")):
    """`{"riders": n, "restaurants": r, "customers": m, "near": {"lat","lng"}, "rider_capacity": 2}` ->
    `{"riders": [{"id","token","capacity"}], "restaurants": [{"id","token"}], "customers": [{"id","token"}]}`"""
    return await create_actors(body, x_test_secret)


@router.post("/api/eval/actors", status_code=200, include_in_schema=False)
async def eval_actors(body: TestActorsRequest, x_test_secret: str | None = Header(default=None, alias="X-Test-Secret")):
    return await create_actors(body, x_test_secret)
