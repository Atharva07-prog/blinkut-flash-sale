from __future__ import annotations

import os
import tempfile

import pytest
from httpx import ASGITransport, AsyncClient

from services.gateway.protection import CircuitBreaker, FlashWaitingRoom, TokenBucketRateLimiter
from shared.config import Settings
from shared.db import Database, reset_db_singleton


def test_waiting_room_and_rate_limiter_shed_load():
    limiter = TokenBucketRateLimiter(rate_per_sec=1.0, burst=2)
    assert limiter.allow("k")[0] is True
    assert limiter.allow("k")[0] is True
    allowed, retry_after = limiter.allow("k")
    assert allowed is False
    assert retry_after >= 1

    wr = FlashWaitingRoom(max_concurrent=1, enabled=True)
    assert wr.try_enter()[0] is True
    ok, wr_retry = wr.try_enter()
    assert ok is False
    assert wr_retry >= 1
    wr.exit()
    assert wr.try_enter()[0] is True


@pytest.mark.asyncio
async def test_gateway_returns_429_with_retry_after_and_catalog_stays_up(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "spike.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path)))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            setup = (await client.post("/api/eval/setup", json={"store_id": "s-cap", "product_id": "p-cap", "stock": 10, "users": 1})).json()
            hdr = {"Authorization": f"Bearer {setup['users'][0]['token']}"}

            # Trigger open circuit breaker for inventory
            for _ in range(5):
                app.state.inv_cb.record_failure()
            assert app.state.inv_cb.status()["state"] == "OPEN"

            # Reserve sheds cleanly with 429 + Retry-After
            r = await client.post("/api/cart/reserve", json={"store_id": "s-cap", "product_id": "p-cap", "qty": 1}, headers=hdr)
            assert r.status_code == 429
            assert "retry-after" in {k.lower() for k in r.headers.keys()}

            # Catalog STILL stays up with degraded indicator!
            cat = await client.get("/api/stores/s-cap/products")
            assert cat.status_code == 200
            assert cat.headers.get("X-Catalog-Degraded") == "true"
            assert cat.json()["count"] >= 1
        reset_db_singleton(None)
