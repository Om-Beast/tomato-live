"""Tomato Live — order dispatch and live tracking backend.

One deployable, clear modules:
  routers/   HTTP surface (auth, orders, riders, payments, support, admin, test hooks)
  services/  business logic (order state machine, dispatch engine, payments, AI support, delays)
  location_store.py  Redis GEO rider location store      events.py  real-time fan-out (SSE)
"""
from __future__ import annotations

import logging
from pathlib import Path
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from sqlalchemy import select, text

from app.config import settings
from app.db import db
from app.errors import install_error_handlers
from app.models import User
from app.ratelimit import RateLimitMiddleware
from app.routers import admin, auth, orders, payments, restaurants, riders, support, test_hooks
from app.runtime import rt
from app.security import hash_password
from app.services.dispatch import Dispatcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("tomato")
VERSION = "1.0.0"
STATIC = Path(__file__).parent / "static"


async def _seed_admin() -> None:
    if not (settings.admin_email and settings.admin_password):
        return
    async with db.tx() as s:
        exists = (await s.execute(select(User.id).where(User.email == settings.admin_email.lower()))).first()
        if not exists:
            s.add(User(id="adm_root", role="admin", name="Admin", email=settings.admin_email.lower(),
                       password_hash=hash_password(settings.admin_password)))
            log.info("seeded admin %s", settings.admin_email)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.create_all()
    await _seed_admin()
    await rt.bus.start()
    rt.dispatcher = Dispatcher()
    await rt.dispatcher.start()
    log.info("Tomato Live up: db=%s location_store=%s", "sqlite" if db.is_sqlite else "postgres",
             type(rt.store).__name__)
    if settings.jwt_secret.startswith("dev-only"):
        log.warning("JWT_SECRET is the development default; set a strong secret in production")
    yield
    await rt.dispatcher.stop()
    await rt.bus.stop()
    await rt.store.close()
    await db.dispose()


DESCRIPTION = """
Order dispatch + live tracking backend for **Tomato** (50k orders/day in one city).

**Auth:** `Authorization: Bearer <JWT>` — get one from `POST /api/auth/login` or the test hook
`POST /api/test/actors`. Roles: `customer`, `restaurant`, `rider`, `admin`.

**Errors** always look like `{"error": {"code", "message", "details", "request_id"}}`.

**Flow:** customer `POST /api/orders` (Idempotency-Key) → restaurant `ACCEPTED` → `READY` → dispatcher offers
it to the nearest available rider (30 s to accept, else next rider) → rider accepts → `PICKED_UP` → `DELIVERED`.
Customers watch `GET /api/orders/{id}/track` (SSE) for status, rider location and ETA.
"""

app = FastAPI(title="Tomato Live API", version=VERSION, description=DESCRIPTION, lifespan=lifespan,
              docs_url="/docs", redoc_url="/redoc")
install_error_handlers(app)
app.add_middleware(RateLimitMiddleware)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
                   expose_headers=["Idempotent-Replayed", "X-Request-ID", "Retry-After"])


@app.middleware("http")
async def request_context(request: Request, call_next):
    rid = request.headers.get("x-request-id") or uuid.uuid4().hex[:16]
    request.state.request_id = rid
    start = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Request-ID"] = rid
    ms = (time.perf_counter() - start) * 1000
    if not request.url.path.endswith("/location") or response.status_code >= 400:
        log.info("%s %s -> %s %.1fms rid=%s", request.method, request.url.path, response.status_code, ms, rid)
    return response


for r in (auth.router, orders.router, riders.router, payments.router, support.router, restaurants.router,
          admin.router, test_hooks.router):
    app.include_router(r)


@app.get("/demo/track", include_in_schema=False)
async def track_demo():
    """Tiny browser client for the SSE stream: /demo/track?order_id=...&token=..."""
    return FileResponse(STATIC / "track.html", media_type="text/html")


@app.get("/", tags=["meta"], summary="Service info")
async def root():
    return {"service": "tomato-live", "version": VERSION, "docs": "/docs", "health": "/health",
            "tracking_demo": "/demo/track?order_id=<id>&token=<customer JWT>"}


@app.get("/health", tags=["meta"], summary="Liveness + dependency check")
async def health():
    checks = {}
    try:
        async with db.tx() as s:
            await s.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:  # pragma: no cover
        checks["database"] = f"error: {exc.__class__.__name__}"
    if settings.redis_url:
        try:
            await rt.store.redis.ping()  # type: ignore[attr-defined]
            checks["redis"] = "ok"
        except Exception as exc:  # pragma: no cover
            checks["redis"] = f"error: {exc.__class__.__name__}"
    ok = all(v == "ok" for v in checks.values())
    return {"status": "ok" if ok else "degraded", "checks": checks,
            "location_store": type(rt.store).__name__, "version": VERSION}
