"""Token-bucket rate limiting (bonus).

Keyed by the authenticated principal (JWT `sub`) when present, otherwise by client IP.
Location pings get their own, tighter bucket per rider (a healthy app sends one every 5 s).
Webhooks, test hooks, docs and health checks are exempt. Buckets are per process; with several
instances you would move them to Redis (INCR + EXPIRE or a Lua token bucket).
"""
from __future__ import annotations

import time

import jwt
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.config import settings

EXEMPT_PREFIXES = ("/api/payments/webhook", "/api/test", "/api/eval", "/docs", "/redoc", "/openapi.json", "/health")


class TokenBucket:
    __slots__ = ("rate", "capacity", "tokens", "updated")

    def __init__(self, per_minute: int, burst: int):
        self.rate = per_minute / 60.0
        self.capacity = float(burst)
        self.tokens = float(burst)
        self.updated = time.monotonic()

    def take(self) -> float:
        """Returns 0 if allowed, else seconds until a token is available."""
        now = time.monotonic()
        self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
        self.updated = now
        if self.tokens >= 1:
            self.tokens -= 1
            return 0.0
        return (1 - self.tokens) / self.rate


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app):
        super().__init__(app)
        self.buckets: dict[str, TokenBucket] = {}

    def _identity(self, request: Request) -> str:
        auth = request.headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            try:
                sub = jwt.decode(auth[7:], options={"verify_signature": False}).get("sub")
                if sub:
                    return f"u:{sub}"
            except jwt.PyJWTError:
                pass
        fwd = request.headers.get("x-forwarded-for")
        return "ip:" + (fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else "?"))

    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        if not settings.rate_limit_enabled or path.startswith(EXEMPT_PREFIXES) or request.method == "OPTIONS":
            return await call_next(request)
        ident = self._identity(request)
        if path.startswith("/api/riders/") and path.endswith("/location"):
            key, per_min = f"loc:{ident}", settings.location_pings_per_minute
        else:
            key, per_min = f"api:{ident}", settings.rate_limit_per_minute
        bucket = self.buckets.get(key)
        if bucket is None:
            if len(self.buckets) > 100_000:
                self.buckets.clear()  # crude memory bound
            bucket = self.buckets[key] = TokenBucket(per_min, burst=max(10, per_min // 4))
        wait = bucket.take()
        if wait > 0:
            return JSONResponse({"error": {"code": "RATE_LIMITED", "message": "Too many requests, slow down",
                                           "details": {"retry_after_seconds": round(wait, 2)},
                                           "request_id": getattr(request.state, "request_id", None)}},
                                status_code=429, headers={"Retry-After": str(max(1, int(wait + 0.999)))})
        return await call_next(request)
