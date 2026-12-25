from __future__ import annotations

import os
import tempfile

import pytest
from httpx import ASGITransport, AsyncClient

from shared.config import Settings
from shared.db import Database, reset_db_singleton


@pytest.mark.asyncio
async def test_open_endpoints_are_locked_and_eval_setup_remains_open(monkeypatch):
    """Regression test ensuring demo, ops, token-minting, and order routes cannot be abused."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "sec.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        monkeypatch.setenv("ENABLE_EVAL_SETUP", "true")
        monkeypatch.setenv("ADMIN_API_TOKEN", "strong-admin-test-token")
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path)))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. /api/eval/setup remains callable per grader spec
            setup = await client.post(
                "/api/eval/setup",
                json={"store_id": "sec-s", "product_id": "sec-p", "stock": 2, "users": 2},
            )
            assert setup.status_code == 200
            u1, u2 = setup.json()["users"]
            u1_hdr = {"Authorization": f"Bearer {u1['token']}"}
            u2_hdr = {"Authorization": f"Bearer {u2['token']}"}
            admin_hdr = {"X-Admin-Token": "strong-admin-test-token"}

            # Create an order owned by user-1
            res = (await client.post("/api/cart/reserve", json={"store_id": "sec-s", "product_id": "sec-p", "qty": 1}, headers=u1_hdr)).json()
            order = (await client.post("/api/checkout", json={"reservation_id": res["reservation_id"]}, headers={**u1_hdr, "Idempotency-Key": "sec-k1"})).json()
            order_id = order["id"]

            # 2. /api/auth/token cannot mint arbitrary tokens without admin auth
            assert (await client.post("/api/auth/token", json={"user_id": "victim"})).status_code == 401
            assert (await client.post("/api/auth/token", json={"user_id": "victim"}, headers=admin_hdr)).status_code == 200

            # 3. /api/demo/trigger-webhook/{id} cannot confirm orders for free without admin auth
            assert (await client.post(f"/api/demo/trigger-webhook/{order_id}?succeed=true")).status_code == 401
            assert (await client.post(f"/api/demo/trigger-webhook/{order_id}?succeed=true", headers=u1_hdr)).status_code == 401

            # 4. /api/ops/* and /api/internal/audit require admin auth
            assert (await client.post("/api/ops/spike-config", json={"waiting_room_enabled": False})).status_code == 401
            assert (await client.get("/api/ops/overview")).status_code == 401
            assert (await client.get("/api/ops/dlq")).status_code == 401
            assert (await client.post("/api/ops/dlq/replay", json={})).status_code == 401
            assert (await client.post("/api/aiops/ask", json={"question": "status?"})).status_code == 401
            assert (await client.get("/api/internal/audit")).status_code == 401
            assert (await client.get("/api/internal/audit", headers=admin_hdr)).status_code == 200

            # 5. GET /api/orders/{id}: unauthenticated -> 401, wrong user -> 403, owner -> 200, admin -> 200
            assert (await client.get(f"/api/orders/{order_id}")).status_code == 401
            assert (await client.get(f"/api/orders/{order_id}", headers=u2_hdr)).status_code == 403
            assert (await client.get(f"/api/orders/{order_id}", headers=u1_hdr)).status_code == 200
            assert (await client.get(f"/api/orders/{order_id}", headers=admin_hdr)).status_code == 200

            # 6. Admin can trigger demo webhook (and order stays PENDING_PAYMENT before that!)
            assert (await client.get(f"/api/orders/{order_id}", headers=u1_hdr)).json()["status"] == "PENDING_PAYMENT"
            assert (await client.post(f"/api/demo/trigger-webhook/{order_id}?succeed=true", headers=admin_hdr)).status_code == 200
            assert (await client.get(f"/api/orders/{order_id}", headers=u1_hdr)).json()["status"] == "CONFIRMED"
        reset_db_singleton(None)


@pytest.mark.asyncio
async def test_admin_endpoints_fail_closed_when_token_unset(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "sec2.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        monkeypatch.delenv("ADMIN_API_TOKEN", raising=False)
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path, admin_api_token="")))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            r = await client.post("/api/auth/token", json={"user_id": "any"})
            assert r.status_code == 403
            r2 = await client.post("/api/ops/spike-config", json={"waiting_room_enabled": False})
            assert r2.status_code == 403
        reset_db_singleton(None)
