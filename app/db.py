"""Database engine + transaction helper.

Postgres is the production source of truth. SQLite is supported for zero-setup local runs;
because SQLite allows only one writer, every SQLite transaction is serialised through an
asyncio lock (Postgres gets real concurrency and relies on row locks + conditional updates).
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TypeVar
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

log = logging.getLogger("tomato.db")
T = TypeVar("T")


def _normalise_url(url: str) -> tuple[str, dict]:
    """Accept the URLs hosting providers hand out (postgres://..., ?sslmode=require)."""
    connect_args: dict = {}
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if url.startswith("postgresql://"):
        url = "postgresql+asyncpg://" + url[len("postgresql://"):]
    if url.startswith("postgresql+asyncpg://"):
        parts = urlsplit(url)
        query = dict(parse_qsl(parts.query))
        sslmode = query.pop("sslmode", None)
        query.pop("channel_binding", None)
        if sslmode in {"require", "verify-full", "verify-ca"}:
            connect_args["ssl"] = "require"
        url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))
        # Works behind PgBouncer / Neon pooled endpoints.
        connect_args["statement_cache_size"] = 0
    return url, connect_args


class Database:
    def __init__(self, url: str):
        self.url, connect_args = _normalise_url(url)
        self.is_sqlite = self.url.startswith("sqlite")
        kwargs: dict = {"connect_args": connect_args, "pool_pre_ping": not self.is_sqlite}
        if not self.is_sqlite:
            kwargs.update(pool_size=settings.db_pool_size, max_overflow=settings.db_pool_size * 2)
        self.engine: AsyncEngine = create_async_engine(self.url, **kwargs)
        self.sessionmaker = async_sessionmaker(self.engine, expire_on_commit=False)
        self._sqlite_lock = asyncio.Lock()

    @contextlib.asynccontextmanager
    async def tx(self) -> AsyncIterator[AsyncSession]:
        """One unit of work: commits on success, rolls back on any exception."""
        lock = self._sqlite_lock if self.is_sqlite else contextlib.nullcontext()
        async with lock:  # type: ignore[attr-defined]
            async with self.sessionmaker() as session:
                async with session.begin():
                    yield session

    async def run(self, fn: Callable[[AsyncSession], Awaitable[T]], attempts: int = 4) -> T:
        """Run `fn` in a transaction, retrying on Postgres deadlock / serialization failure."""
        for attempt in range(1, attempts + 1):
            try:
                async with self.tx() as s:
                    return await fn(s)
            except DBAPIError as exc:  # pragma: no cover - only reachable on Postgres contention
                sqlstate = getattr(getattr(exc, "orig", None), "sqlstate", None) or \
                    getattr(getattr(getattr(exc, "orig", None), "__cause__", None), "sqlstate", None)
                if sqlstate in {"40P01", "40001"} and attempt < attempts:
                    log.warning("retrying transaction after %s (attempt %s)", sqlstate, attempt)
                    await asyncio.sleep(0.02 * attempt)
                    continue
                raise
        raise RuntimeError("unreachable")

    async def create_all(self) -> None:
        from app.models import Base
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def dispose(self) -> None:
        await self.engine.dispose()


db = Database(settings.database_url)
