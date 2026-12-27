# Tomato Live — Architecture

One deployable (FastAPI, Python 3.13) with clear module boundaries, backed by **Postgres** (source
of truth) and **Redis** (rider locations + real-time fan-out).

```mermaid
flowchart LR
  C[Customer app] -- REST + SSE --> API
  RS[Restaurant app] -- REST --> API
  RD[Rider app] -- "GPS ping every 5s\npoll / accept offers" --> API
  PSP[Payment provider] -- "signed webhook" --> API
  subgraph API[FastAPI process]
    R[routers: auth · orders · riders · payments · support · admin · test hooks]
    O[orders service\nstate machine + idempotency]
    D[dispatcher loop\noffers · timeouts · offline sweep · batching · surge]
    T[tracking\nETA + SSE streams]
    P[payments\nHMAC · replay window · dedupe]
    AI[AI support agent\ntool calls + guardrail]
  end
  O & D & P --> PG[(Postgres\norders · offers · order_events\npayment_events · idempotency_keys)]
  RD -.-> LS
  D --> LS[(Redis\nGEO set · last-seen zset\nrider hashes)]
  T <--> PS[(Redis pub/sub)]
  AI --> LLM[[LLM: Claude / OpenAI-compatible]]
```

| Module | Responsibility |
|---|---|
| `app/routers/*` | HTTP surface, auth dependencies, request validation |
| `app/services/orders.py` | idempotent creation, state machine (compare-and-set), read models |
| `app/services/dispatch.py` | dispatch loop, offer lifecycle, atomic accept, offline handling, batching, surge |
| `app/location_store.py` | Redis GEO location store (+ in-memory grid index for local runs) |
| `app/events.py` | per-order fan-out (Redis pub/sub across instances) |
| `app/geo.py` | haversine, bearing, ETA model |
| `app/services/payments.py` | webhook verification + idempotent processing |
| `app/services/support.py`, `delays.py` | AI agent, tools, guardrail, deterministic delay classification |
| `app/ratelimit.py` | token-bucket rate limiting |

## 1. Data model (Postgres)

| Table | Key columns | Why |
|---|---|---|
| `users` | id, role, email, password_hash (scrypt) | one identity table for all four roles |
| `restaurants` / `customers` / `riders` | id = users.id | role-specific data. `riders.active_orders` has `CHECK (active_orders BETWEEN 0 AND capacity)` |
| `orders` | status, rider_id, payment_status, **version**, promised_at, per-stage timestamps | `version` is bumped on every change and doubles as the event sequence |
| `offers` | order_id, rider_id, status, expires_at | **partial unique index: one `PENDING` offer per order** and **one `ACCEPTED` offer per order** |
| `order_events` | (order_id, seq) unique | append-only, ordered log → SSE replay, AI timeline, audit |
| `idempotency_keys` | PK (principal_id, key), request_hash, stored response | exactly-once order creation |
| `payment_events` | PK = provider event id | duplicate webhooks become no-ops |

Rider locations are **not** in Postgres: they are high-frequency and only the latest value matters.

## 2. Order state machine

```
PLACED ──► ACCEPTED ──► READY ──► PICKED_UP ──► DELIVERED
  │           │           │
  └───────────┴───────────┴──► CANCELLED
```
* Allowed edges live in one table (`TRANSITIONS`). Anything else → `409 INVALID_TRANSITION` with the allowed list.
* Actor rules: restaurant → `ACCEPTED`, `READY`; **assigned** rider → `PICKED_UP`, `DELIVERED`.
* Cancellation: customer only while `PLACED` (food not cooking yet); restaurant until `READY`; admin until pickup; nobody after pickup.
* Every transition is a compare-and-set — `UPDATE orders SET status=:to, version=version+1 WHERE id=:id AND status=:from`.
  Ten concurrent "READY" calls → one 200, nine 409s (tested).
* Cancel / deliver releases the rider's capacity slot in the same transaction and withdraws open offers.

**Idempotent creation.** The `Idempotency-Key` row is inserted *first*, inside the same transaction as the order.
A concurrent duplicate blocks on the primary key until the first commits, then gets a unique violation and
replays the stored response (`Idempotent-Replayed: true`). Same key + different body → `409 IDEMPOTENCY_KEY_REUSED`.
20 parallel identical requests → exactly one order (tested).

## 3. Location store (Redis)

```
tomato:riders:geo         GEO (sorted set of geohashes)   GEOSEARCH ... BYRADIUS ASC COUNT  -> nearest riders
tomato:riders:seen        ZSET rider -> last ping ts       ZRANGEBYSCORE -inf (now-60)       -> who went offline
tomato:rider:{id}         HASH lat, lng, ts, speed          latest fix + learned speed (EWMA)
tomato:rider:{id}:orders  SET active order ids             who to push tracking updates to
```
* **A ping is one atomic Lua script** (one round trip): it drops out-of-order pings (older client `ts`), updates
  the EWMA speed (ignoring GPS jumps > 40 m/s), `GEOADD`s and `ZADD`s. **Zero SQL writes on the hot path.**
* **Nearest-rider query:** `GEOSEARCH` is O(log N + M); then `ZMSCORE` filters to riders seen in the last 60 s.
* **Offline detection:** a sweeper every 5 s pops riders whose last ping is > 60 s old from the GEO index, expires
  their open offers (the order moves on immediately) and notifies their customers. If a rider who *accepted*
  an order stays silent for a further 120 s before pickup, the order is revoked and re-dispatched.

**How location writes scale.** Tomato does 50k orders/day; assume ~3,000 riders online at peak → 3,000 / 5 s =
**600 pings/s**. One Redis node does >100k simple ops/s, and each ping is a single script call, so this is <1% of
one node. Beyond that: shard the GEO set by city/zone (`tomato:riders:geo:{zone}`), run API instances statelessly
behind a load balancer, and if history is needed, write pings asynchronously to a stream (Redis Streams/Kafka) for
batch insert into a time-series store — never synchronously into Postgres.

## 4. Dispatch

The dispatcher wakes on every `READY`, reject, delivery/cancel, offline event, and at least once per second:

1. **Expire** offers past their 30 s window (`UPDATE ... WHERE status='PENDING' AND expires_at <= now`).
2. Load `READY` orders with no rider and **no open offer**, oldest first.
3. For each: `GEOSEARCH` around the restaurant (radius widens with surge: 4 km → 8 km → 12 km), drop riders that
   recently declined/timed out on this order, drop riders with no free slot
   (`capacity − active_orders − open offers`), score candidates and insert **one** offer (30 s).
   * score = distance; +1 km penalty for already-loaded riders (spread load);
   * **batching (bonus):** −2 km (−3 km under surge) if the rider already holds a not-yet-picked-up order from the
     same restaurant (≤ 500 m) going the same way (drops ≤ 2.5 km apart or bearing within 35°) — one trip, two orders.
   * **surge-aware (bonus):** surge = waiting orders / online riders. Above 1 the search radius widens and batching is
     favoured; surge also inflates the "awaiting rider" part of the ETA.
4. Rider polls `GET /api/riders/{id}/offers`, then accepts or rejects. Reject → next rider immediately.

### How double assignment is prevented (walkthrough Q1)

Not by the dispatcher being careful — by the **database** refusing. Acceptance is **one transaction with three
compare-and-set updates**; if any matches 0 rows, everything rolls back:

```sql
UPDATE offers SET status='ACCEPTED' WHERE id=:offer AND status='PENDING' AND expires_at > now();   -- window still open
UPDATE orders SET rider_id=:rider   WHERE id=:order AND rider_id IS NULL AND status='READY';       -- nobody has it
UPDATE riders SET active_orders=active_orders+1 WHERE id=:rider AND active_orders < capacity;      -- slot free
```
Postgres takes a row lock on the first UPDATE of each row; a concurrent transaction waits, then **re-evaluates the
WHERE clause against the committed row** (READ COMMITTED) and matches 0 rows → `409`. Backstops: partial unique
index (one ACCEPTED offer per order), partial unique index (one PENDING offer per order), and the CHECK constraint on
capacity. Lock order is always offers → orders → riders, so these transactions cannot deadlock (and `db.run` retries
on `40P01`/`40001` anyway). This holds with many API instances and many dispatcher loops running at once.

Proof: `tests/test_integration.py::test_accept_storm_single_winner` (30 parallel accepts → 1 winner),
`test_db_level_guarantee_capacity_race` (bypasses the dispatcher, two offers for a capacity-1 rider fired through a
barrier → exactly one 200 and one `RIDER_AT_CAPACITY`), and `scripts/simulate.py` (100 riders, 300 orders in 2 min →
0 double assignments, `GET /api/admin/integrity` → ok).

### What happens when a rider accepts after the timeout (walkthrough Q2)

The accept's first UPDATE requires `expires_at > now()`, so it matches 0 rows even if the sweeper hasn't run yet →
`409 OFFER_EXPIRED`. By then the offer is (or is about to be) `EXPIRED` and the order has a new `PENDING` offer for the
next nearest rider; that rider is excluded from re-offers for this order for 2 minutes. If the sweeper and the late
accept race, both are conditional on `status='PENDING'`, so exactly one wins: either the accept lands inside the
window (valid) or it is rejected. There is never a state where the order "belongs" to two riders.

## 5. Live tracking + ETA

* `GET /api/orders/{id}/track` is **Server-Sent Events** (simple, proxy-friendly, auto-reconnect; tracking is
  server→client only, so WebSockets add nothing). Events: `snapshot`, `status` (durable, `id: <seq>`), `location`,
  `rider_offline`. The stream subscribes *before* reading the backlog, so no event can fall in the gap.
* **Ordering:** durable events carry the per-order `seq` (= `orders.version`), written in the same transaction as the
  change and published *after* commit. Clients drop anything `seq ≤ last seen`; reconnecting with `Last-Event-ID`
  replays exactly the missed events from `order_events`.
* **ETA** = remaining prep (restaurant's avg prep − time since accepted) vs. rider→restaurant travel (whichever is
  longer) + pickup buffer + restaurant→customer travel + drop-off buffer. Travel = haversine × 1.35 road factor ÷ the
  rider's learned speed (EWMA, clamped 2.5–12 m/s; default 5.5 m/s ≈ 20 km/h). Recomputed on every ping.
* With Redis, publishes go through pub/sub so any instance can serve any order's stream.

## 6. Payments webhook

`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
1. HMAC over the **raw bytes** (never re-serialised JSON), constant-time compare, multiple `v1` allowed (secret
   rotation). Forged/tampered → `401 INVALID_SIGNATURE`.
2. `|now − t| ≤ 300 s`, otherwise `401 SIGNATURE_EXPIRED` → a captured request can't be replayed later.
3. Event id is the PK of `payment_events` → a duplicate delivery inside the window is acknowledged (`200
   {"duplicate": true}`) but changes nothing; concurrent duplicates are serialised by the PK.
4. The order update is itself conditional (`payment_status != 'PAID'`), so a late `payment.failed` can't flip a paid order.

## 7. AI support (grounded)

`POST /api/support/ask` → an agent loop (Anthropic Messages tool-use, or any OpenAI-compatible API) with five
**read-only, user-scoped** tools: `list_my_orders`, `get_order_status`, `get_live_tracking`, `get_order_timeline`,
`diagnose_delay`. Grounding:
* the system prompt forbids stating anything not returned by a tool;
* **guardrail:** the answer is scanned for status claims ("has been delivered", "out for delivery", "was cancelled");
  if one contradicts the real status, the answer is replaced by the deterministic template answer;
* no key / timeout / provider error → the deterministic answer (built from the same tools) — the endpoint never breaks
  and can't invent a status;
* every response returns `facts` and `tool_calls`, so you can audit what it was grounded on.

**Delay classification** (for ops, `GET /api/admin/delays`, and as an AI tool) is deterministic: `PAYMENT_PENDING`,
`RESTAURANT_NOT_RESPONDING`, `KITCHEN_DELAY`, `NO_RIDER_AVAILABLE`, `RIDER_OFFERS_DECLINED`, `RIDER_OFFLINE`,
`RIDER_FAR_FROM_RESTAURANT`, `WAITING_FOR_PICKUP`, `LONG_DISTANCE`, `RUNNING_LATE` (projected arrival vs. `promised_at`).
The model explains reasons; it never decides them.

## 8. Trade-offs and what I'd do next

| Decision | Why | Cost / next step |
|---|---|---|
| Sequential offers (one rider at a time) | never two riders racing for the same order; fair | worst case adds 30 s per decline → shorter timeout under surge, or broadcast to top-3 with first-accept-wins (the atomic accept already supports that) |
| Riders poll offers | dead simple for the graders' simulator, works through any proxy | push offers over the same SSE/WebSocket channel in a real app |
| Dispatch at `READY` (as specified) | matches the brief | real systems pre-assign during cooking (ready_at − rider travel time) |
| One process runs API + dispatcher | one deployable, cheap | split dispatcher into its own worker; safe already because correctness is in the DB |
| Haversine ETA | no paid maps API, adapts via learned speed | road-network routing (OSRM/Google), historical prep times per restaurant & hour |
| Rate limits in process memory | zero deps | Redis token bucket when running >1 instance |
| `create_all` instead of migrations | fast to ship | Alembic migrations |
