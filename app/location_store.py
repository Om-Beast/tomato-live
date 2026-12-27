"""Rider location store: high-frequency writes, nearest-rider queries, offline detection.

Production backend is Redis:
  tomato:riders:geo         GEO set (sorted set of geohashes)  -> GEOSEARCH nearest riders, O(log N + M)
  tomato:riders:seen        sorted set rider_id -> last ping ts -> offline sweep = ZRANGEBYSCORE
  tomato:rider:{id}         hash lat/lng/ts/speed              -> latest fix + learned speed
  tomato:rider:{id}:orders  set of active order ids            -> who to push tracking updates to

A ping is ONE atomic Lua call (one network round trip, zero SQL writes). The script also drops
out-of-order pings (older client timestamp than the stored one) so a late packet can never move
a rider backwards.

The in-memory backend (uniform grid index) implements the same interface for local runs/tests.
"""
from __future__ import annotations

import math
import time
from collections import defaultdict
from typing import Protocol

from app.geo import haversine_km

GEO_KEY = "tomato:riders:geo"
SEEN_KEY = "tomato:riders:seen"


def rider_key(rider_id: str) -> str:
    return f"tomato:rider:{rider_id}"


def rider_orders_key(rider_id: str) -> str:
    return f"tomato:rider:{rider_id}:orders"


class LocationStore(Protocol):
    async def update(self, rider_id: str, lat: float, lng: float, ts: float) -> dict | None: ...
    async def get(self, rider_id: str) -> dict | None: ...
    async def get_many(self, rider_ids: list[str]) -> dict[str, dict]: ...
    async def nearby(self, lat: float, lng: float, radius_km: float, count: int, online_since: float) -> list[tuple[str, float]]: ...
    async def sweep_offline(self, cutoff_ts: float) -> list[str]: ...
    async def count_online(self, online_since: float) -> int: ...
    async def add_rider_order(self, rider_id: str, order_id: str) -> None: ...
    async def remove_rider_order(self, rider_id: str, order_id: str) -> None: ...
    async def rider_orders(self, rider_id: str) -> set[str]: ...
    async def close(self) -> None: ...


_EWMA = 0.3
_MAX_PLAUSIBLE_MPS = 40.0  # anything faster is a GPS jump; don't learn speed from it


def _blend_speed(prev: dict | None, lat: float, lng: float, ts: float) -> float | None:
    if not prev:
        return None
    dt = ts - prev["ts"]
    prev_speed = prev.get("speed")
    if 1.0 <= dt <= 120.0:
        inst = haversine_km(prev["lat"], prev["lng"], lat, lng) * 1000 / dt
        if inst <= _MAX_PLAUSIBLE_MPS:
            return inst if prev_speed is None else _EWMA * inst + (1 - _EWMA) * prev_speed
    return prev_speed


class MemoryLocationStore:
    CELL_DEG = 0.01  # ~1.1 km cells

    def __init__(self) -> None:
        self._recs: dict[str, dict] = {}
        self._cells: dict[tuple[int, int], set[str]] = defaultdict(set)
        self._cell_of: dict[str, tuple[int, int]] = {}
        self._orders: dict[str, set[str]] = defaultdict(set)

    def _cell(self, lat: float, lng: float) -> tuple[int, int]:
        return (math.floor(lat / self.CELL_DEG), math.floor(lng / self.CELL_DEG))

    async def update(self, rider_id, lat, lng, ts):
        prev = self._recs.get(rider_id)
        if prev and prev["ts"] > ts:
            return None  # out-of-order ping
        rec = {"lat": lat, "lng": lng, "ts": ts, "speed": _blend_speed(prev, lat, lng, ts)}
        self._recs[rider_id] = rec
        cell = self._cell(lat, lng)
        old = self._cell_of.get(rider_id)
        if old != cell:
            if old is not None:
                self._cells[old].discard(rider_id)
            self._cells[cell].add(rider_id)
            self._cell_of[rider_id] = cell
        return rec

    async def get(self, rider_id):
        rec = self._recs.get(rider_id)
        return dict(rec) if rec else None

    async def get_many(self, rider_ids):
        return {r: dict(self._recs[r]) for r in rider_ids if r in self._recs}

    async def nearby(self, lat, lng, radius_km, count, online_since):
        dlat = radius_km / 111.0
        dlng = radius_km / (111.0 * max(0.1, math.cos(math.radians(lat))))
        c0 = self._cell(lat - dlat, lng - dlng)
        c1 = self._cell(lat + dlat, lng + dlng)
        out: list[tuple[str, float]] = []
        for ci in range(c0[0], c1[0] + 1):
            for cj in range(c0[1], c1[1] + 1):
                for rid in self._cells.get((ci, cj), ()):
                    rec = self._recs[rid]
                    if rec["ts"] < online_since:
                        continue
                    d = haversine_km(lat, lng, rec["lat"], rec["lng"])
                    if d <= radius_km:
                        out.append((rid, d))
        out.sort(key=lambda x: x[1])
        return out[:count]

    async def sweep_offline(self, cutoff_ts):
        gone = []
        for rid, cell in list(self._cell_of.items()):
            if self._recs[rid]["ts"] < cutoff_ts:
                self._cells[cell].discard(rid)
                del self._cell_of[rid]
                gone.append(rid)
        return gone  # the last fix stays in _recs for history / support answers

    async def count_online(self, online_since):
        return sum(1 for rid in self._cell_of if self._recs[rid]["ts"] >= online_since)

    async def add_rider_order(self, rider_id, order_id):
        self._orders[rider_id].add(order_id)

    async def remove_rider_order(self, rider_id, order_id):
        self._orders[rider_id].discard(order_id)

    async def rider_orders(self, rider_id):
        return set(self._orders.get(rider_id, ()))

    async def close(self):
        return None


_UPDATE_LUA = """
local prev = redis.call('HMGET', KEYS[1], 'lat', 'lng', 'ts', 'speed')
local lat, lng, ts = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
if prev[3] and tonumber(prev[3]) > ts then
  return {0, prev[4] or ''}
end
local speed = prev[4]
if speed == false or speed == '' then speed = nil else speed = tonumber(speed) end
if prev[1] and prev[3] then
  local dt = ts - tonumber(prev[3])
  if dt >= 1 and dt <= 120 then
    local r = 6371008.8
    local p1, p2 = math.rad(tonumber(prev[1])), math.rad(lat)
    local dp, dl = p2 - p1, math.rad(lng - tonumber(prev[2]))
    local a = math.sin(dp/2)^2 + math.cos(p1)*math.cos(p2)*math.sin(dl/2)^2
    local inst = 2 * r * math.asin(math.sqrt(a)) / dt
    if inst <= 40 then
      if speed then speed = 0.3*inst + 0.7*speed else speed = inst end
    end
  end
end
local s = ''
if speed then s = tostring(speed) end
redis.call('HSET', KEYS[1], 'lat', ARGV[2], 'lng', ARGV[3], 'ts', ARGV[4], 'speed', s)
redis.call('GEOADD', KEYS[2], lng, lat, ARGV[1])
redis.call('ZADD', KEYS[3], ts, ARGV[1])
return {1, s}
"""


def _parse_rec(raw: dict) -> dict | None:
    if not raw or "lat" not in raw:
        return None
    speed = raw.get("speed")
    return {"lat": float(raw["lat"]), "lng": float(raw["lng"]), "ts": float(raw["ts"]),
            "speed": float(speed) if speed not in (None, "") else None}


class RedisLocationStore:
    def __init__(self, url: str) -> None:
        import redis.asyncio as aioredis
        self.redis = aioredis.from_url(url, decode_responses=True, health_check_interval=30)
        self._update = self.redis.register_script(_UPDATE_LUA)

    async def update(self, rider_id, lat, lng, ts):
        ok, speed = await self._update(keys=[rider_key(rider_id), GEO_KEY, SEEN_KEY],
                                       args=[rider_id, repr(lat), repr(lng), repr(ts)])
        if int(ok) == 0:
            return None
        return {"lat": lat, "lng": lng, "ts": ts, "speed": float(speed) if speed else None}

    async def get(self, rider_id):
        return _parse_rec(await self.redis.hgetall(rider_key(rider_id)))

    async def get_many(self, rider_ids):
        if not rider_ids:
            return {}
        pipe = self.redis.pipeline(transaction=False)
        for r in rider_ids:
            pipe.hgetall(rider_key(r))
        out = {}
        for r, raw in zip(rider_ids, await pipe.execute()):
            rec = _parse_rec(raw)
            if rec:
                out[r] = rec
        return out

    async def nearby(self, lat, lng, radius_km, count, online_since):
        res = await self.redis.execute_command(
            "GEOSEARCH", GEO_KEY, "FROMLONLAT", lng, lat, "BYRADIUS", radius_km, "km", "ASC",
            "COUNT", count, "WITHDIST")
        if not res:
            return []
        ids = [r[0] for r in res]
        scores = await self.redis.zmscore(SEEN_KEY, ids)
        return [(rid, float(dist)) for (rid, dist), seen in zip(res, scores)
                if seen is not None and float(seen) >= online_since]

    async def sweep_offline(self, cutoff_ts):
        stale = await self.redis.zrangebyscore(SEEN_KEY, "-inf", f"({cutoff_ts}")
        if stale:
            pipe = self.redis.pipeline(transaction=True)
            pipe.zrem(GEO_KEY, *stale)
            pipe.zrem(SEEN_KEY, *stale)
            await pipe.execute()
        return list(stale)

    async def count_online(self, online_since):
        return int(await self.redis.zcount(SEEN_KEY, online_since, "+inf"))

    async def add_rider_order(self, rider_id, order_id):
        await self.redis.sadd(rider_orders_key(rider_id), order_id)

    async def remove_rider_order(self, rider_id, order_id):
        await self.redis.srem(rider_orders_key(rider_id), order_id)

    async def rider_orders(self, rider_id):
        return set(await self.redis.smembers(rider_orders_key(rider_id)))

    async def close(self):
        await self.redis.aclose()


def build_location_store(redis_url: str | None) -> LocationStore:
    return RedisLocationStore(redis_url) if redis_url else MemoryLocationStore()


def now_ts() -> float:
    return time.time()
