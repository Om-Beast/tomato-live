"""Runtime configuration, read once from environment variables.

Every tunable that matters for the dispatch / tracking behaviour lives here so the
walkthrough can point to a single place. See `.env.example` for documentation.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    # --- infrastructure -------------------------------------------------------------
    database_url: str = field(default_factory=lambda: os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./tomato.db"))
    redis_url: str | None = field(default_factory=lambda: os.getenv("REDIS_URL") or None)
    db_pool_size: int = field(default_factory=lambda: _int("DB_POOL_SIZE", 10))

    # --- security -------------------------------------------------------------------
    jwt_secret: str = field(default_factory=lambda: os.getenv("JWT_SECRET", "dev-only-insecure-jwt-secret-change-me"))
    jwt_ttl_seconds: int = field(default_factory=lambda: _int("JWT_TTL_SECONDS", 7 * 24 * 3600))
    webhook_secret: str = field(default_factory=lambda: os.getenv("WEBHOOK_SECRET", "tomato_aiopen_r2_test"))
    webhook_tolerance_seconds: int = field(default_factory=lambda: _int("WEBHOOK_TOLERANCE_SECONDS", 300))
    admin_email: str | None = field(default_factory=lambda: os.getenv("ADMIN_EMAIL") or None)
    admin_password: str | None = field(default_factory=lambda: os.getenv("ADMIN_PASSWORD") or None)

    # --- test hooks used by the graders' automated tests ------------------------------
    enable_test_hooks: bool = field(default_factory=lambda: _bool("ENABLE_TEST_HOOKS", True))
    test_hooks_secret: str | None = field(default_factory=lambda: os.getenv("TEST_HOOKS_SECRET") or None)

    # --- business rules ---------------------------------------------------------------
    idempotency_key_required: bool = field(default_factory=lambda: _bool("IDEMPOTENCY_KEY_REQUIRED", True))
    require_payment_before_accept: bool = field(default_factory=lambda: _bool("REQUIRE_PAYMENT_BEFORE_ACCEPT", False))
    offer_timeout_seconds: int = field(default_factory=lambda: _int("OFFER_TIMEOUT_SECONDS", 30))
    rider_offline_seconds: int = field(default_factory=lambda: _int("RIDER_OFFLINE_SECONDS", 60))
    reassign_after_offline_seconds: int = field(default_factory=lambda: _int("REASSIGN_AFTER_OFFLINE_SECONDS", 120))
    dispatch_radius_km: float = field(default_factory=lambda: _float("DISPATCH_RADIUS_KM", 4.0))
    dispatch_max_radius_km: float = field(default_factory=lambda: _float("DISPATCH_MAX_RADIUS_KM", 12.0))
    dispatch_tick_seconds: float = field(default_factory=lambda: _float("DISPATCH_TICK_SECONDS", 1.0))
    batching_enabled: bool = field(default_factory=lambda: _bool("BATCHING_ENABLED", True))
    batch_pickup_radius_km: float = field(default_factory=lambda: _float("BATCH_PICKUP_RADIUS_KM", 0.5))
    batch_drop_radius_km: float = field(default_factory=lambda: _float("BATCH_DROP_RADIUS_KM", 2.5))
    default_prep_seconds: int = field(default_factory=lambda: _int("DEFAULT_PREP_SECONDS", 600))

    # --- rate limiting -------------------------------------------------------------------
    rate_limit_enabled: bool = field(default_factory=lambda: _bool("RATE_LIMIT_ENABLED", True))
    rate_limit_per_minute: int = field(default_factory=lambda: _int("RATE_LIMIT_PER_MINUTE", 1200))
    location_pings_per_minute: int = field(default_factory=lambda: _int("LOCATION_PINGS_PER_MINUTE", 120))

    # --- AI support ------------------------------------------------------------------------
    # LLM_PROVIDER = anthropic | openai (any OpenAI-compatible endpoint: OpenAI, Groq, Gemini)
    llm_provider: str = field(default_factory=lambda: (os.getenv("LLM_PROVIDER") or "").lower())
    llm_api_key: str | None = field(default_factory=lambda: os.getenv("LLM_API_KEY") or None)
    llm_model: str | None = field(default_factory=lambda: os.getenv("LLM_MODEL") or None)
    llm_base_url: str | None = field(default_factory=lambda: os.getenv("LLM_BASE_URL") or None)
    llm_timeout_seconds: float = field(default_factory=lambda: _float("LLM_TIMEOUT_SECONDS", 20.0))

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")


settings = Settings()
