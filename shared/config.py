from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool(key: str, default: bool = False) -> bool:
    val = os.getenv(key)
    if val is None:
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


def _int(key: str, default: int) -> int:
    val = os.getenv(key)
    return int(val) if val is not None and val.strip() != "" else default


def _float(key: str, default: float) -> float:
    val = os.getenv(key)
    return float(val) if val is not None and val.strip() != "" else default


@dataclass
class Settings:
    env: str = field(default_factory=lambda: os.getenv("ENV", "development"))
    port: int = field(default_factory=lambda: _int("PORT", 8000))

    # Backends
    db_backend: str = field(default_factory=lambda: os.getenv("DB_BACKEND", "sqlite").lower())
    sqlite_path: str = field(default_factory=lambda: os.getenv("SQLITE_PATH", "./data/blinkut.db"))
    database_url: str = field(
        default_factory=lambda: os.getenv("DATABASE_URL", "postgresql://blinkut:blinkut@localhost:5432/blinkut")
    )

    broker_backend: str = field(default_factory=lambda: os.getenv("BROKER_BACKEND", "sqlite").lower())
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    stream_partitions: int = field(default_factory=lambda: _int("STREAM_PARTITIONS", 8))
    cache_ttl_seconds: int = field(default_factory=lambda: _int("CACHE_TTL_SECONDS", 15))

    # Auth & Webhooks
    jwt_secret: str = field(default_factory=lambda: os.getenv("JWT_SECRET", "blinkut-dev-jwt-secret-change-in-prod"))
    admin_api_token: str = field(default_factory=lambda: os.getenv("ADMIN_API_TOKEN", ""))
    internal_service_token: str = field(
        default_factory=lambda: os.getenv("INTERNAL_SERVICE_TOKEN", "blinkut-internal-service-token-change-in-prod")
    )
    payment_webhook_secret: str = field(
        default_factory=lambda: os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    )
    webhook_tolerance_seconds: int = field(default_factory=lambda: _int("WEBHOOK_TOLERANCE_SECONDS", 300))

    # Eval hook
    enable_eval_setup: bool = field(default_factory=lambda: _bool("ENABLE_EVAL_SETUP", True))

    # Inventory & Saga
    reservation_ttl_seconds: int = field(default_factory=lambda: _int("RESERVATION_TTL_SECONDS", 120))
    ttl_sweep_interval_seconds: float = field(default_factory=lambda: _float("TTL_SWEEP_INTERVAL_SECONDS", 1.0))
    outbox_poll_interval_seconds: float = field(default_factory=lambda: _float("OUTBOX_POLL_INTERVAL_SECONDS", 0.05))
    payment_timeout_seconds: int = field(default_factory=lambda: _int("PAYMENT_TIMEOUT_SECONDS", 30))
    mock_payment_auto_webhook: bool = field(default_factory=lambda: _bool("MOCK_PAYMENT_AUTO_WEBHOOK", False))
    mock_payment_delay_ms: int = field(default_factory=lambda: _int("MOCK_PAYMENT_DELAY_MS", 200))
    mock_payment_failure_rate: float = field(default_factory=lambda: _float("MOCK_PAYMENT_FAILURE_RATE", 0.0))

    # Spike protection
    rate_limit_reserve_per_sec: float = field(default_factory=lambda: _float("RATE_LIMIT_RESERVE_PER_SEC", 500.0))
    rate_limit_reserve_burst: int = field(default_factory=lambda: _int("RATE_LIMIT_RESERVE_BURST", 1000))
    rate_limit_catalog_per_sec: float = field(default_factory=lambda: _float("RATE_LIMIT_CATALOG_PER_SEC", 2000.0))
    waiting_room_enabled: bool = field(default_factory=lambda: _bool("WAITING_ROOM_ENABLED", True))
    waiting_room_max_concurrent: int = field(default_factory=lambda: _int("WAITING_ROOM_MAX_CONCURRENT", 200))
    waiting_room_max_queue: int = field(default_factory=lambda: _int("WAITING_ROOM_MAX_QUEUE", 1000))
    inventory_timeout_seconds: float = field(default_factory=lambda: _float("INVENTORY_TIMEOUT_SECONDS", 2.0))

    # Downstream URLs
    inventory_service_url: str = field(default_factory=lambda: os.getenv("INVENTORY_SERVICE_URL", "http://127.0.0.1:8002"))
    catalog_service_url: str = field(default_factory=lambda: os.getenv("CATALOG_SERVICE_URL", "http://127.0.0.1:8001"))
    checkout_service_url: str = field(default_factory=lambda: os.getenv("CHECKOUT_SERVICE_URL", "http://127.0.0.1:8003"))
    notification_service_url: str = field(default_factory=lambda: os.getenv("NOTIFICATION_SERVICE_URL", "http://127.0.0.1:8004"))
    aiops_service_url: str = field(default_factory=lambda: os.getenv("AIOPS_SERVICE_URL", "http://127.0.0.1:8005"))

    # Optional LLM API keys for AI Ops Copilot
    openai_api_key: str = field(default_factory=lambda: os.getenv("OPENAI_API_KEY", ""))
    gemini_api_key: str = field(default_factory=lambda: os.getenv("GEMINI_API_KEY", ""))

    # Worker reliability
    consumer_max_retries: int = field(default_factory=lambda: _int("CONSUMER_MAX_RETRIES", 3))


def get_settings() -> Settings:
    return Settings()
