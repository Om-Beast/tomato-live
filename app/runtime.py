"""Process-wide singletons wired up at startup (see app.main.lifespan)."""
from __future__ import annotations

from typing import TYPE_CHECKING

from app.config import settings
from app.events import EventBus
from app.location_store import LocationStore, build_location_store

if TYPE_CHECKING:  # pragma: no cover
    from app.services.dispatch import Dispatcher


class Runtime:
    def __init__(self) -> None:
        self.store: LocationStore = build_location_store(settings.redis_url)
        self.bus = EventBus(settings.redis_url)
        self.dispatcher: "Dispatcher | None" = None


rt = Runtime()
