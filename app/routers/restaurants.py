from __future__ import annotations

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select

from app.db import db
from app.models import Restaurant
from app.security import Principal, current_principal

router = APIRouter(prefix="/api/restaurants", tags=["restaurants"])


@router.get("", summary="List restaurants")
async def list_restaurants(_: Principal = Depends(current_principal), limit: int = Query(default=50, ge=1, le=500)):
    async with db.tx() as s:
        rows = (await s.execute(select(Restaurant).limit(limit))).scalars().all()
    return {"restaurants": [{"id": r.id, "name": r.name, "lat": r.lat, "lng": r.lng,
                             "avg_prep_seconds": r.avg_prep_seconds} for r in rows]}
