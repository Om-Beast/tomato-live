# 🍅 Tomato Live — order dispatch & live tracking backend

FastAPI · Postgres · Redis GEO · Server-Sent Events · signed webhooks · grounded AI support

**Live URL:** `https://<your-app>.onrender.com` · **API docs (OpenAPI):** `/docs` · **Health:** `/health` · **Tracking demo:** `/demo/track?order_id=…&token=…`

When food is ready, the nearest available rider gets a 30-second offer; if it isn't accepted it moves to the next
rider. The database guarantees an order never has two riders and a rider never carries more than their capacity —
verified by a 100-rider / 300-order simulation with **0 double assignments** and by race tests that fire parallel
accepts. Design details: **[ARCHITECTURE.md](ARCHITECTURE.md)**.

---

## Feature status

| # | Requirement | Status | Where |
|---|---|---|---|
| V1 | JWT auth, roles (customer, restaurant, rider, admin), validation, one error format | ✅ | `security.py`, `errors.py` |
| V2 | State machine PLACED→ACCEPTED→READY→PICKED_UP→DELIVERED + cancellation rules, idempotent creation | ✅ | `services/orders.py` |
| V3 | High-frequency pings in Redis GEO, 60 s silence → offline | ✅ | `location_store.py` |
| V4 | Dispatch to nearest available rider, 30 s accept or next rider, race-safe | ✅ | `services/dispatch.py` |
| V5 | Live tracking (SSE) with rider location, status and updating ETA | ✅ | `routers/orders.py`, `geo.py` |
| V6 | Signed payment webhook: signature, replay window, idempotent | ✅ | `services/payments.py` |
| V7 | AI support from real data via tool calls, no invented status, delay classification | ✅ | `services/support.py`, `delays.py` |
| G1 | Integration tests for dispatch races | ✅ 23 tests | `tests/` |
| G2 | Simulator: 300 orders, 100 moving riders | ✅ | `scripts/simulate.py` |
| Bonus | Batching 2 orders on one route · surge-aware assignment · rate limiting | ✅ | `dispatch.py`, `ratelimit.py` |
| Extra | SSE replay via `Last-Event-ID`, out-of-order ping rejection, offline-rider reassignment, `/api/admin/integrity`, browser tracking demo, CI | ✅ | |

## Quick start

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload            # SQLite + in-memory location store, zero setup
# or the production setup:
docker compose up --build                # API + Postgres + Redis on :8000
```
Open http://localhost:8000/docs.

## Required contract

| Method & path | Who | Notes |
|---|---|---|
| `POST /api/orders` | customer | **`Idempotency-Key` header required.** Body: `{"restaurant_id", "items":[{"name","quantity","price"}], "delivery_location":{"lat","lng"}}` (delivery defaults to the customer's home) |
| `POST /api/orders/{id}/status` | restaurant / rider / customer / admin | `{"status": "ACCEPTED"\|"READY"\|"PICKED_UP"\|"DELIVERED"\|"CANCELLED", "reason"?}` |
| `GET /api/orders/{id}` | parties of the order | order JSON incl. `id`, `status`, `rider_id`, `eta_seconds`, live `tracking` |
| `GET /api/orders/{id}/track` | parties of the order | **SSE** stream (see below) |
| `GET /api/orders/{id}/events` | parties of the order | durable, ordered event log |
| `POST /api/riders/{id}/location` | that rider | `{"lat","lng","ts"?}` every ~5 s |
| `GET /api/riders/{id}/offers` | that rider | `{"offers":[{"offer_id","order_id","expires_in_seconds","pickup","dropoff","batched_with"}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept` | that rider | 200, or 409 `OFFER_EXPIRED` / `ORDER_ALREADY_ASSIGNED` / `RIDER_AT_CAPACITY`; repeat accept → 200 (idempotent) |
| `POST /api/riders/{id}/offers/{offerId}/reject` | that rider | offer moves to the next rider immediately |
| `POST /api/payments/webhook` | payment provider | `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` |
| `POST /api/support/ask` | customer | `{"order_id"?, "question"}` |
| `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me` | anyone | JWT issuing |
| `GET /api/admin/metrics`, `/api/admin/integrity`, `/api/admin/delays` | admin | ops views |

**Test hooks (kept exactly as specified)**
* `POST /api/test/actors` `{"riders": n, "restaurants": r, "customers": m, "near": {"lat","lng"}, "rider_capacity": 2}` →
  `{"riders":[{"id","token","capacity"}], "restaurants":[{"id","token"}], "customers":[{"id","token"}]}`.
  Riders start online at a random spot within 3 km of `near` and must keep pinging to stay online. Optional `"admins": 1`.
* `GET /api/riders/{id}/offers` → `{"offers":[{"offer_id","order_id"}]}`
* Webhook secret on the deployment: `WEBHOOK_SECRET` env var.

**Error format (everywhere):**
```json
{"error": {"code": "INVALID_TRANSITION", "message": "Cannot move order from PLACED to READY",
           "details": {"from": "PLACED", "to": "READY", "allowed": ["ACCEPTED", "CANCELLED"]}, "request_id": "9f2c…"}}
```
Codes: `VALIDATION_ERROR` (400), `UNAUTHORIZED`/`INVALID_TOKEN`/`INVALID_SIGNATURE`/`SIGNATURE_EXPIRED` (401),
`FORBIDDEN` (403), `*_NOT_FOUND` (404), `INVALID_TRANSITION`/`CANCELLATION_NOT_ALLOWED`/`IDEMPOTENCY_KEY_REUSED`/
`OFFER_EXPIRED`/`ORDER_ALREADY_ASSIGNED`/`RIDER_AT_CAPACITY` (409), `RATE_LIMITED` (429).

### Real-time channel (SSE)

`GET /api/orders/{id}/track` with `Authorization: Bearer <token>` or `?token=<token>` (browsers' `EventSource` can't set headers).

```
event: snapshot      full order + tracking, sent first
event: status        id: <seq>   {"event":"RIDER_ASSIGNED","seq":4,"status":"READY","rider_id":"rdr_…"}
event: location      {"lat":12.97,"lng":77.59,"eta_seconds":640,"phase":"to_customer"}   (every rider ping)
event: rider_offline {"rider_id":"rdr_…"}
```
Status events are strictly ordered by `seq`; reconnect with `Last-Event-ID: <seq>` to replay exactly what you missed.
The stream ends after `DELIVERED`/`CANCELLED`.

### Walk-through with curl

```bash
B=http://localhost:8000
A=$(curl -s -XPOST $B/api/test/actors -H 'content-type: application/json' \
  -d '{"riders":3,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}')
CUS=$(echo $A | jq -r .customers[0].token); RES=$(echo $A | jq -r .restaurants[0].token); RESID=$(echo $A | jq -r .restaurants[0].id)
OID=$(curl -s -XPOST $B/api/orders -H "authorization: Bearer $CUS" -H "Idempotency-Key: $(uuidgen)" -H 'content-type: application/json' \
  -d "{\"restaurant_id\":\"$RESID\",\"items\":[{\"name\":\"Dosa\",\"quantity\":2,\"price\":120}],\"delivery_location\":{\"lat\":12.98,\"lng\":77.60}}" | jq -r .id)
curl -s -XPOST $B/api/orders/$OID/status -H "authorization: Bearer $RES" -H 'content-type: application/json' -d '{"status":"ACCEPTED"}'
curl -s -XPOST $B/api/orders/$OID/status -H "authorization: Bearer $RES" -H 'content-type: application/json' -d '{"status":"READY"}'
# each rider: GET /api/riders/{id}/offers -> POST .../offers/{offer_id}/accept -> PICKED_UP -> DELIVERED
curl -N "$B/api/orders/$OID/track?token=$CUS"        # live stream
```

Signing a webhook:
```bash
BODY='{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"'$OID'","amount":240}}'; T=$(date +%s)
SIG=$(printf "%s.%s" "$T" "$BODY" | openssl dgst -sha256 -hmac "$WEBHOOK_SECRET" | sed 's/^.* //')
curl -XPOST $B/api/payments/webhook -H "X-Signature: t=$T,v1=$SIG" -H 'content-type: application/json' -d "$BODY"
```

## Tests & simulation

```bash
pytest -q                                                        # 22 pass, 1 Postgres-only test skipped
TEST_DATABASE_URL=postgresql://postgres@localhost/tomato_test TEST_REDIS_URL=redis://localhost:6379/1 pytest -q   # 23 pass
python scripts/simulate.py --base http://localhost:8000          # 100 riders, 300 orders, 120 s
```
Tests cover: auth + error envelope, 20 parallel same-key orders → 1 order, illegal and concurrent transitions,
cancellation rules, nearest-rider choice + event order, 30 parallel accepts → 1 winner, offer timeout → next rider
and late accept → 409, reject → next rider, capacity never exceeded, **DB-level capacity race bypassing the
dispatcher**, offline detection and recovery, out-of-order pings, forged / tampered / stale / duplicate webhooks,
SSE ordering + `Last-Event-ID` replay, AI grounding and scoping, signature/ETA/guardrail unit tests.

Latest simulator run (Postgres + Redis, local):
```
orders created            : 300  (failed: 0)
idempotent retries        : 27 -> deduped 27
final statuses            : {'DELIVERED': 300}
batched offers accepted   : 57
late accepts (after 30 s) : all rejected with 409 OFFER_EXPIRED, order moved to next rider
READY->assigned latency   : p50 0.6s  p95 1.5s  (max 31.6s = one offer timed out, next rider took it)
location pings            : 3600
max orders held by a rider: 2 (capacity 2)
DOUBLE ASSIGNMENTS        : 0       server integrity check: ok
RESULT: PASS - zero double assignment, capacity respected
```

## Deployment (Render + Neon, free tiers)

1. **Postgres:** create a free project on [neon.tech](https://neon.tech) → copy the connection string.
2. **Render:** New → Blueprint → pick this repo (`render.yaml` creates the web service + a free Redis-compatible Key Value).
   When asked, set `DATABASE_URL` (Neon string) and `WEBHOOK_SECRET` (value from the brief). Optional: `LLM_API_KEY` (+ `LLM_PROVIDER`, `LLM_MODEL`, `LLM_BASE_URL`).
3. Check `https://<app>.onrender.com/health` → `{"status":"ok","checks":{"database":"ok","redis":"ok"}}`.
4. Free Render instances sleep after 15 min idle; an uptime pinger on `/health` every 5 min keeps it warm.

All settings are documented in [`.env.example`](.env.example).

## AI usage log

_Required by the brief — keep this honest and in your own words._

| What | Tool | How I used it / what I checked myself |
|---|---|---|
| Reading the brief, first architecture draft | Claude | Discussed options (Redis GEO vs PostGIS, SSE vs WebSocket, offer broadcast vs sequential); chose and documented the trade-offs |
| Code generation | Claude | Generated modules, then I read every file, ran it locally, and changed what I didn't agree with |
| Tests & simulator | Claude | Reviewed the race tests and ran them on SQLite and Postgres + Redis; ran the 300-order simulation |
| Docs | Claude | README / ARCHITECTURE drafted with AI, edited by me |
