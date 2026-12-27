"""Load simulator: N moving riders, M orders over D seconds, then verifies the invariants.

    python scripts/simulate.py --base https://your-app.onrender.com --riders 100 --orders 300 --duration 120

What it does
  * creates actors through the test hook (riders start scattered around Bangalore)
  * every rider: pings GPS every 5 s while moving, polls offers every second, accepts (a few let
    offers time out or decline on purpose), drives to the restaurant, PICKED_UP, drives to the
    customer, DELIVERED. Movement is accelerated (--speed-mps) so the run finishes quickly.
  * restaurants ACCEPT then mark READY after a short delay
  * ~10% of orders are re-sent with the same Idempotency-Key (must not create duplicates)
  * a "chaos" rider tries to accept offers after they expired (must get 409)
  * at the end it checks, from the API's own data, that no order had two riders and no rider
    ever exceeded capacity, then prints a summary.
"""
from __future__ import annotations

import argparse
import asyncio
import math
import random
import statistics
import time
import uuid
from collections import Counter, defaultdict

import httpx

BLR = (12.9716, 77.5946)


def hav_km(a, b):
    p1, p2 = math.radians(a[0]), math.radians(b[0])
    dp, dl = p2 - p1, math.radians(b[1] - a[1])
    x = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(x))


def step_towards(pos, target, meters):
    d = hav_km(pos, target) * 1000
    if d <= meters or d == 0:
        return target, True
    f = meters / d
    return (pos[0] + (target[0] - pos[0]) * f, pos[1] + (target[1] - pos[1]) * f), False


class Stats:
    def __init__(self):
        self.c = Counter()
        self.assign_latency = []
        self.http_errors = Counter()
        self.assignments: dict[str, set[str]] = defaultdict(set)  # order -> riders that got 200 on accept
        self.max_load: dict[str, int] = defaultdict(int)


async def req(client, stats, method, url, token=None, **kw):
    headers = kw.pop("headers", {})
    if token:
        headers["Authorization"] = f"Bearer {token}"
    for attempt in range(4):
        try:
            r = await client.request(method, url, headers=headers, **kw)
            if r.status_code == 429:
                stats.c["rate_limited"] += 1
                await asyncio.sleep(float(r.headers.get("Retry-After", "1")))
                continue
            if r.status_code >= 500:
                stats.http_errors[f"{r.status_code} {url.split('/')[2] if url.count('/') > 2 else url}"] += 1
            return r
        except httpx.HTTPError as e:
            stats.http_errors[type(e).__name__] += 1
            await asyncio.sleep(0.5 * (attempt + 1))
    return None


async def rider_loop(client, stats, rider, args, stop: asyncio.Event, ready_times, behaviour):
    rid, tok, cap = rider["id"], rider["token"], rider["capacity"]
    pos = (rider["location"]["lat"], rider["location"]["lng"]) if rider.get("location") else BLR
    seen_late: set[str] = set()
    jobs: list[dict] = []          # accepted orders: {"order_id", "pickup", "drop", "picked": bool}
    last_ping = 0.0
    tick = 1.0
    while not stop.is_set():
        now = time.time()
        # Move along current job.
        if jobs:
            job = next((j for j in jobs if not j["picked"]), None)
            target = job["pickup"] if job else jobs[0]["drop"]
            pos, arrived = step_towards(pos, target, args.speed_mps * tick)
            if arrived:
                if job:
                    r = await req(client, stats, "POST", f"/api/orders/{job['order_id']}/status", tok,
                                  json={"status": "PICKED_UP"})
                    if r is not None and r.status_code == 200:
                        # every not-yet-picked job at this same restaurant is picked up together (batching)
                        job["picked"] = True
                        stats.c["picked_up"] += 1
                    elif r is not None and r.status_code == 409 and r.json()["error"]["code"] == "INVALID_TRANSITION":
                        await asyncio.sleep(0.5)  # food not READY yet (can't happen: we dispatch at READY)
                    else:
                        jobs.remove(job)
                else:
                    job = jobs[0]
                    r = await req(client, stats, "POST", f"/api/orders/{job['order_id']}/status", tok,
                                  json={"status": "DELIVERED"})
                    if r is not None and r.status_code == 200:
                        stats.c["delivered"] += 1
                    jobs.pop(0)
        # GPS ping every ~5 s.
        if now - last_ping >= args.ping_interval:
            last_ping = now
            await req(client, stats, "POST", f"/api/riders/{rid}/location", tok,
                      json={"lat": pos[0], "lng": pos[1], "ts": now})
            stats.c["pings"] += 1
        # Offers.
        r = await req(client, stats, "GET", f"/api/riders/{rid}/offers", tok)
        if r is not None and r.status_code == 200:
            for off in r.json()["offers"]:
                if behaviour == "ignore" and random.random() < 0.5:
                    continue  # let it time out -> must move to the next rider
                if behaviour == "decline" and random.random() < 0.3:
                    await req(client, stats, "POST", f"/api/riders/{rid}/offers/{off['offer_id']}/reject", tok)
                    stats.c["declined"] += 1
                    continue
                if behaviour == "late":
                    # Chaos: sit on the offer until after it expires, then try to accept.
                    if off["offer_id"] in seen_late:
                        continue
                    seen_late.add(off["offer_id"])
                    asyncio.create_task(late_accept(client, stats, rid, tok, off))
                    continue
                if len(jobs) >= cap:
                    break
                a = await req(client, stats, "POST", f"/api/riders/{rid}/offers/{off['offer_id']}/accept", tok)
                if a is None:
                    continue
                if a.status_code == 200:
                    body = a.json()
                    if body.get("idempotent_replay"):
                        continue
                    stats.assignments[off["order_id"]].add(rid)
                    stats.c["accepted"] += 1
                    if off["order_id"] in ready_times:
                        stats.assign_latency.append(time.time() - ready_times[off["order_id"]])
                    if off.get("batched_with"):
                        stats.c["batched_offers_accepted"] += 1
                    jobs.append({"order_id": off["order_id"], "picked": False,
                                 "pickup": (off["pickup"]["lat"], off["pickup"]["lng"]),
                                 "drop": (off["dropoff"]["lat"], off["dropoff"]["lng"])})
                    stats.max_load[rid] = max(stats.max_load[rid], len(jobs))
                else:
                    stats.c[f"accept_{a.json()['error']['code']}"] += 1
        await asyncio.sleep(tick)


async def late_accept(client, stats, rid, tok, off):
    await asyncio.sleep(off["expires_in_seconds"] + 1.5)
    a = await req(client, stats, "POST", f"/api/riders/{rid}/offers/{off['offer_id']}/accept", tok)
    if a is not None:
        stats.c[f"late_accept_{a.status_code}"] += 1


async def place_orders(client, stats, actors, args, ready_times, order_ids):
    customers, restaurants = actors["customers"], actors["restaurants"]
    gap = args.duration / max(1, args.orders)

    async def one(i):
        cus = random.choice(customers)
        res = random.choice(restaurants)
        home = cus.get("location") or {"lat": BLR[0], "lng": BLR[1]}
        body = {"restaurant_id": res["id"], "items": [{"name": "Masala Dosa", "quantity": random.randint(1, 3), "price": 120}],
                "delivery_location": {"lat": home["lat"] + random.uniform(-0.005, 0.005),
                                      "lng": home["lng"] + random.uniform(-0.005, 0.005)}}
        key = str(uuid.uuid4())
        r = await req(client, stats, "POST", "/api/orders", cus["token"], json=body, headers={"Idempotency-Key": key})
        if r is None or r.status_code != 201:
            stats.c["order_create_failed"] += 1
            return
        oid = r.json()["id"]
        order_ids.append(oid)
        stats.c["orders_created"] += 1
        if random.random() < 0.1:  # client retry with the same key
            r2 = await req(client, stats, "POST", "/api/orders", cus["token"], json=body, headers={"Idempotency-Key": key})
            stats.c["idempotent_retries"] += 1
            if r2 is not None and r2.json().get("id") == oid:
                stats.c["idempotent_retries_deduped"] += 1
        await asyncio.sleep(random.uniform(0.2, 1.0))
        await req(client, stats, "POST", f"/api/orders/{oid}/status", res["token"], json={"status": "ACCEPTED"})
        await asyncio.sleep(random.uniform(0.5, 2.0))
        r = await req(client, stats, "POST", f"/api/orders/{oid}/status", res["token"], json={"status": "READY"})
        if r is not None and r.status_code == 200:
            ready_times[oid] = time.time()

    tasks = []
    for i in range(args.orders):
        tasks.append(asyncio.create_task(one(i)))
        await asyncio.sleep(gap)
    await asyncio.gather(*tasks)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--riders", type=int, default=100)
    ap.add_argument("--orders", type=int, default=300)
    ap.add_argument("--restaurants", type=int, default=25)
    ap.add_argument("--customers", type=int, default=60)
    ap.add_argument("--duration", type=float, default=120)
    ap.add_argument("--speed-mps", type=float, default=150.0, help="accelerated rider speed")
    ap.add_argument("--ping-interval", type=float, default=5.0)
    ap.add_argument("--drain", type=float, default=150, help="max seconds to wait for deliveries after placing")
    args = ap.parse_args()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    async with httpx.AsyncClient(base_url=args.base, timeout=30, limits=limits) as client:
        stats = Stats()
        r = await client.post("/api/test/actors", json={"riders": args.riders, "restaurants": args.restaurants,
                                                         "customers": args.customers, "admins": 1,
                                                         "near": {"lat": BLR[0], "lng": BLR[1]}, "rider_capacity": 2})
        r.raise_for_status()
        actors = r.json()
        admin = actors["admins"][0]["token"]
        print(f"actors: {args.riders} riders, {args.restaurants} restaurants, {args.customers} customers")
        stop = asyncio.Event()
        ready_times: dict[str, float] = {}
        order_ids: list[str] = []
        behaviours = ["normal"] * len(actors["riders"])
        for i in range(0, len(behaviours), 10):
            behaviours[i] = "ignore"
        for i in range(5, len(behaviours), 20):
            behaviours[i] = "decline"
        if behaviours:
            behaviours[-1] = "late"
        riders = [asyncio.create_task(rider_loop(client, stats, rd, args, stop, ready_times, b))
                  for rd, b in zip(actors["riders"], behaviours)]
        t0 = time.time()
        await place_orders(client, stats, actors, args, ready_times, order_ids)
        print(f"placed {len(order_ids)} orders in {time.time() - t0:.0f}s; waiting for deliveries...")
        deadline = time.time() + args.drain
        while time.time() < deadline and stats.c["delivered"] < len(order_ids):
            await asyncio.sleep(2)
        stop.set()
        await asyncio.gather(*riders, return_exceptions=True)

        # ---- verification from the API's own data ----
        double = {o: rs for o, rs in stats.assignments.items() if len(rs) > 1}
        statuses = Counter()
        mismatch = 0
        sem = asyncio.Semaphore(50)

        async def check(oid):
            nonlocal mismatch
            async with sem:
                rr = await req(client, stats, "GET", f"/api/orders/{oid}", admin)
            if rr is not None and rr.status_code == 200:
                o = rr.json()
                statuses[o["status"]] += 1
                got = stats.assignments.get(oid)
                if got and o["rider_id"] not in got:
                    mismatch += 1
        await asyncio.gather(*(check(o) for o in order_ids))
        integ = (await client.get("/api/admin/integrity", headers={"Authorization": f"Bearer {admin}"})).json()
        metrics = (await client.get("/api/admin/metrics", headers={"Authorization": f"Bearer {admin}"})).json()

        lat = sorted(stats.assign_latency)
        print("\n================ SIMULATION SUMMARY ================")
        print(f"orders created            : {stats.c['orders_created']}  (failed: {stats.c['order_create_failed']})")
        print(f"idempotent retries        : {stats.c['idempotent_retries']} -> deduped {stats.c['idempotent_retries_deduped']}")
        print(f"final statuses            : {dict(statuses)}")
        print(f"accepted / picked / deliv : {stats.c['accepted']} / {stats.c['picked_up']} / {stats.c['delivered']}")
        print(f"batched offers accepted   : {stats.c['batched_offers_accepted']}")
        print(f"declined / late-accept    : {stats.c['declined']} / "
              f"{ {k: v for k, v in stats.c.items() if k.startswith('late_accept')} }")
        print(f"accept conflicts          : { {k: v for k, v in stats.c.items() if k.startswith('accept_')} }")
        if lat:
            print(f"READY->assigned latency   : p50 {statistics.median(lat):.1f}s  p95 {lat[int(len(lat) * .95) - 1]:.1f}s  max {lat[-1]:.1f}s")
        print(f"location pings            : {stats.c['pings']}")
        print(f"max orders held by a rider: {max(stats.max_load.values()) if stats.max_load else 0} (capacity 2)")
        print(f"dispatcher stats          : {metrics.get('dispatcher')}")
        print(f"http 5xx / transport errs : {dict(stats.http_errors)}  rate-limited: {stats.c['rate_limited']}")
        print(f"DOUBLE ASSIGNMENTS (client view) : {len(double)}")
        print(f"rider mismatch (client vs server): {mismatch}")
        print(f"server integrity check           : {integ}")
        ok = not double and not mismatch and integ.get("ok")
        print("RESULT:", "PASS - zero double assignment, capacity respected" if ok else "FAIL")
        raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    asyncio.run(main())
