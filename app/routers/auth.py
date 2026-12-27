from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.errors import AppError, conflict
from app.models import Customer, Restaurant, Rider, User, new_id
from app.schemas import LoginRequest, RegisterRequest
from app.security import Principal, current_principal, hash_password, issue_token, verify_password

router = APIRouter(prefix="/api/auth", tags=["auth"])
PREFIX = {"customer": "cus", "restaurant": "res", "rider": "rdr", "admin": "adm"}


@router.post("/register", status_code=201, summary="Create a customer, restaurant or rider account")
async def register(body: RegisterRequest):
    """Admins cannot self-register; the admin account is seeded from ADMIN_EMAIL / ADMIN_PASSWORD."""
    uid = new_id(PREFIX[body.role])
    try:
        async with db.tx() as s:
            s.add(User(id=uid, role=body.role, name=body.name, email=body.email.lower(),
                       password_hash=hash_password(body.password)))
            await s.flush()
            if body.role == "restaurant":
                s.add(Restaurant(id=uid, name=body.name, lat=body.location.lat, lng=body.location.lng,
                                 avg_prep_seconds=body.avg_prep_seconds))
            elif body.role == "rider":
                s.add(Rider(id=uid, name=body.name, capacity=body.capacity, active_orders=0))
            else:
                s.add(Customer(id=uid, home_lat=body.location.lat if body.location else None,
                               home_lng=body.location.lng if body.location else None))
    except IntegrityError:
        raise conflict("EMAIL_TAKEN", "An account with this email already exists")
    return {"id": uid, "role": body.role, "token": issue_token(uid, body.role)}


@router.post("/login", summary="Exchange email + password for a JWT")
async def login(body: LoginRequest):
    async with db.tx() as s:
        user = (await s.execute(select(User).where(User.email == body.email.lower()))).scalar_one_or_none()
    if user is None or not verify_password(body.password, user.password_hash):
        raise AppError(401, "INVALID_CREDENTIALS", "Email or password is incorrect")
    return {"id": user.id, "role": user.role, "token": issue_token(user.id, user.role)}


@router.get("/me", summary="Who am I")
async def me(p: Principal = Depends(current_principal)):
    async with db.tx() as s:
        user = await s.get(User, p.id)
    if user is None:
        raise AppError(401, "UNKNOWN_USER", "Token refers to a user that no longer exists")
    return {"id": user.id, "role": user.role, "name": user.name, "email": user.email}
