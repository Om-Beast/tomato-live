"""Real-time event fan-out for order tracking.

Durable order events (status changes, assignment, payment) are written to `order_events` in the
same transaction as the state change and carry a per-order sequence number (`seq`). They are
published *after* commit, so subscribers never see an event for a change that rolled back.

Ephemeral events (rider_location / eta) are not stored; they are superseded every 5 s anyway.

With REDIS_URL set, publishes go through Redis pub/sub so every API instance can serve SSE
streams for any order. Without Redis, fan-out is in-process (single instance).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections import defaultdict

log = logging.getLogger("tomato.events")
CHANNEL_PREFIX = "tomato:order:"


class EventBus:
    def __init__(self, redis_url: str | None = None) -> None:
        self._subs: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._redis_url = redis_url
        self._redis = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        if not self._redis_url:
            return
        import redis.asyncio as aioredis
        self._redis = aioredis.from_url(self._redis_url, decode_responses=True)
        self._task = asyncio.create_task(self._listen(), name="eventbus-listener")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with contextlib.suppress(BaseException):
                await self._task
        if self._redis:
            await self._redis.aclose()

    async def _listen(self) -> None:
        while True:
            try:
                pubsub = self._redis.pubsub()
                await pubsub.psubscribe(CHANNEL_PREFIX + "*")
                async for msg in pubsub.listen():
                    if msg.get("type") != "pmessage":
                        continue
                    order_id = msg["channel"][len(CHANNEL_PREFIX):]
                    self._fanout(order_id, json.loads(msg["data"]))
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - reconnect loop
                log.exception("event bus listener failed; reconnecting")
                await asyncio.sleep(1)

    def _fanout(self, order_id: str, event: dict) -> None:
        for q in list(self._subs.get(order_id, ())):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                # Slow consumer: drop the oldest ephemeral update, keep the stream moving.
                with contextlib.suppress(asyncio.QueueEmpty):
                    q.get_nowait()
                with contextlib.suppress(asyncio.QueueFull):
                    q.put_nowait(event)

    async def publish(self, order_id: str, event: dict) -> None:
        if self._redis is not None:
            try:
                await self._redis.publish(CHANNEL_PREFIX + order_id, json.dumps(event, default=str))
                return
            except Exception:  # pragma: no cover
                log.exception("redis publish failed; delivering locally")
        self._fanout(order_id, event)

    def subscribe(self, order_id: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=500)
        self._subs[order_id].add(q)
        return q

    def unsubscribe(self, order_id: str, q: asyncio.Queue) -> None:
        subs = self._subs.get(order_id)
        if subs is not None:
            subs.discard(q)
            if not subs:
                self._subs.pop(order_id, None)

    def subscriber_count(self) -> int:
        return sum(len(s) for s in self._subs.values())
