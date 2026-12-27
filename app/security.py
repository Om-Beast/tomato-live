"""JWT auth, password hashing and role-based access dependencies."""
from __future__ import annotations

import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings
from app.errors import AppError

_bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login or the test-actors hook")


@dataclass(frozen=True)
class Principal:
    id: str
    role: str

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


def issue_token(user_id: str, role: str, ttl: int | None = None) -> str:
    now = int(time.time())
    payload = {"sub": user_id, "role": role, "iat": now, "exp": now + (ttl or settings.jwt_ttl_seconds)}
    return jwt.encode(payload, settings.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> Principal:
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=["HS256"], options={"require": ["sub", "exp"]})
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Token has expired")
    except jwt.PyJWTError:
        raise AppError(401, "INVALID_TOKEN", "Token is invalid")
    role = payload.get("role")
    if role not in {"customer", "restaurant", "rider", "admin"}:
        raise AppError(401, "INVALID_TOKEN", "Token has no valid role")
    return Principal(id=str(payload["sub"]), role=role)


# scrypt from the standard library: memory-hard, no native build step needed on deploy.
def hash_password(password: str) -> str:
    salt = os.urandom(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=2 ** 14, r=8, p=1, dklen=32)
    return f"scrypt${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str | None) -> bool:
    if not stored or not stored.startswith("scrypt$"):
        return False
    _, salt_hex, digest_hex = stored.split("$", 2)
    digest = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt_hex), n=2 ** 14, r=8, p=1, dklen=32)
    return hmac.compare_digest(digest.hex(), digest_hex)


def token_from_request(request: Request, creds: HTTPAuthorizationCredentials | None) -> str | None:
    if creds and creds.scheme.lower() == "bearer":
        return creds.credentials
    # EventSource (SSE) in browsers cannot set headers, so ?token= is accepted too.
    return request.query_params.get("token") or request.query_params.get("access_token")


async def current_principal(request: Request,
                            creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> Principal:
    token = token_from_request(request, creds)
    if not token:
        raise AppError(401, "UNAUTHORIZED", "Missing bearer token")
    principal = decode_token(token)
    request.state.principal = principal
    return principal


def require_roles(*roles: str):
    async def _dep(principal: Principal = Depends(current_principal)) -> Principal:
        if principal.role not in roles and not principal.is_admin:
            raise AppError(403, "FORBIDDEN", f"This endpoint requires role: {', '.join(roles)}")
        return principal
    return _dep
