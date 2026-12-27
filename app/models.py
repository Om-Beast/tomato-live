"""Relational data model (source of truth for orders, offers, payments).

Rider *locations* deliberately do NOT live here — they are high-frequency, ephemeral data and
live in the location store (Redis GEO). See ARCHITECTURE.md.
"""
from __future__ import annotations

import enum
import uuid
from datetime import datetime, timezone

from sqlalchemy import (JSON, CheckConstraint, DateTime, Float, ForeignKey, Index, Integer, String,
                        Text, TypeDecorator, UniqueConstraint, text)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def aware(dt: datetime | None) -> datetime | None:
    """SQLite drops tzinfo; normalise everything to aware UTC."""
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:20]}"


class Role(str, enum.Enum):
    customer = "customer"
    restaurant = "restaurant"
    rider = "rider"
    admin = "admin"


class OrderStatus(str, enum.Enum):
    PLACED = "PLACED"
    ACCEPTED = "ACCEPTED"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class OfferStatus(str, enum.Enum):
    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"   # order was cancelled while the offer was open
    REVOKED = "REVOKED"       # accepted, then taken back (rider went offline before pickup)


class PaymentStatus(str, enum.Enum):
    PENDING = "PENDING"
    PAID = "PAID"
    FAILED = "FAILED"


class Base(DeclarativeBase):
    pass


class UTCDateTime(TypeDecorator):
    """Always hand back aware UTC datetimes (SQLite stores naive; Postgres uses timestamptz)."""
    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if value is not None and dialect.name == "sqlite":
            value = aware(value).astimezone(timezone.utc).replace(tzinfo=None)
        return value

    def process_result_value(self, value, dialect):
        return aware(value)


TS = UTCDateTime()


class User(Base):
    __tablename__ = "users"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    role: Mapped[str] = mapped_column(String(16), index=True)
    name: Mapped[str] = mapped_column(String(120))
    email: Mapped[str | None] = mapped_column(String(254), unique=True, nullable=True)
    password_hash: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)


class Restaurant(Base):
    __tablename__ = "restaurants"
    id: Mapped[str] = mapped_column(String(32), ForeignKey("users.id"), primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    lat: Mapped[float] = mapped_column(Float)
    lng: Mapped[float] = mapped_column(Float)
    avg_prep_seconds: Mapped[int] = mapped_column(Integer, default=600)


class Customer(Base):
    __tablename__ = "customers"
    id: Mapped[str] = mapped_column(String(32), ForeignKey("users.id"), primary_key=True)
    home_lat: Mapped[float | None] = mapped_column(Float, nullable=True)
    home_lng: Mapped[float | None] = mapped_column(Float, nullable=True)


class Rider(Base):
    __tablename__ = "riders"
    __table_args__ = (
        # The database itself refuses to let a rider carry more than capacity.
        CheckConstraint("active_orders >= 0 AND active_orders <= capacity", name="ck_rider_capacity"),
    )
    id: Mapped[str] = mapped_column(String(32), ForeignKey("users.id"), primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    capacity: Mapped[int] = mapped_column(Integer, default=2)
    active_orders: Mapped[int] = mapped_column(Integer, default=0)


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (
        Index("ix_orders_dispatch", "status", "rider_id"),
        Index("ix_orders_customer", "customer_id", "created_at"),
    )
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    customer_id: Mapped[str] = mapped_column(String(32), ForeignKey("users.id"))
    restaurant_id: Mapped[str] = mapped_column(String(32), ForeignKey("restaurants.id"))
    rider_id: Mapped[str | None] = mapped_column(String(32), ForeignKey("riders.id"), nullable=True)
    status: Mapped[str] = mapped_column(String(16), default=OrderStatus.PLACED.value)
    payment_status: Mapped[str] = mapped_column(String(16), default=PaymentStatus.PENDING.value)
    items: Mapped[list] = mapped_column(JSON, default=list)
    total_amount: Mapped[float] = mapped_column(Float, default=0.0)
    delivery_lat: Mapped[float] = mapped_column(Float)
    delivery_lng: Mapped[float] = mapped_column(Float)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Monotonic version: bumped on every change; doubles as the per-order event sequence.
    version: Mapped[int] = mapped_column(Integer, default=1)
    batch_with: Mapped[str | None] = mapped_column(String(32), nullable=True)
    promised_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(TS, default=utcnow)
    accepted_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    ready_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    assigned_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    picked_up_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    delivered_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    cancelled_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    paid_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)
    cancel_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    cancelled_by: Mapped[str | None] = mapped_column(String(16), nullable=True)


class Offer(Base):
    __tablename__ = "offers"
    __table_args__ = (
        # At most ONE open offer per order, enforced by the database (partial unique index).
        Index("uq_offers_one_pending_per_order", "order_id", unique=True,
              postgresql_where=text("status = 'PENDING'"), sqlite_where=text("status = 'PENDING'")),
        # At most ONE accepted offer per order, even across instances.
        Index("uq_offers_one_accepted_per_order", "order_id", unique=True,
              postgresql_where=text("status = 'ACCEPTED'"), sqlite_where=text("status = 'ACCEPTED'")),
        Index("ix_offers_rider_status", "rider_id", "status"),
        Index("ix_offers_status_expiry", "status", "expires_at"),
    )
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    order_id: Mapped[str] = mapped_column(String(32), ForeignKey("orders.id"))
    rider_id: Mapped[str] = mapped_column(String(32), ForeignKey("riders.id"))
    status: Mapped[str] = mapped_column(String(16), default=OfferStatus.PENDING.value)
    distance_km: Mapped[float | None] = mapped_column(Float, nullable=True)
    batched_with: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)
    expires_at: Mapped[datetime] = mapped_column(TS)
    responded_at: Mapped[datetime | None] = mapped_column(TS, nullable=True)


class OrderEvent(Base):
    """Append-only, per-order ordered log. Drives SSE replay (Last-Event-ID) and AI grounding."""
    __tablename__ = "order_events"
    __table_args__ = (UniqueConstraint("order_id", "seq", name="uq_order_events_seq"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    order_id: Mapped[str] = mapped_column(String(32), ForeignKey("orders.id"), index=True)
    seq: Mapped[int] = mapped_column(Integer)
    type: Mapped[str] = mapped_column(String(40))
    data: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    principal_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    status_code: Mapped[int] = mapped_column(Integer)
    response: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(TS, default=utcnow)


class PaymentEvent(Base):
    """Every processed webhook event id. The primary key is what makes replays harmless."""
    __tablename__ = "payment_events"
    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    type: Mapped[str] = mapped_column(String(64))
    order_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    amount: Mapped[float | None] = mapped_column(Float, nullable=True)
    outcome: Mapped[str] = mapped_column(String(40))
    received_at: Mapped[datetime] = mapped_column(TS, default=utcnow)
