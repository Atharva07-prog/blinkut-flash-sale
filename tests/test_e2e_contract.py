from __future__ import annotations

import json
import os
import tempfile
import time

import pytest
from httpx import ASGITransport, AsyncClient

from shared.auth import compute_webhook_signature
from shared.config import Settings
from shared.db import Database, reset_db_singleton


@pytest.mark.asyncio
async def test_exact_grader_contract(monkeypatch):
    """Validates every single automated grader hook verbatim."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "e2e.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        monkeypatch.setenv("ENABLE_EVAL_SETUP", "true")
        monkeypatch.setenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path)))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. POST /api/eval/setup
            r_setup = await client.post(
                "/api/eval/setup",
                json={"store_id": "eval-store-1", "product_id": "eval-prod-1", "stock": 1, "users": 3},
            )
            assert r_setup.status_code == 200
            users = r_setup.json()["users"]
            assert len(users) == 3
            assert all("id" in u and "token" in u for u in users)

            # 2. GET /api/stores/:storeId/products
            r_cat = await client.get("/api/stores/eval-store-1/products")
            assert r_cat.status_code == 200
            assert r_cat.json()["products"][0]["available_stock"] == 1

            # 3. POST /api/cart/reserve (winner gets reservation_id, loser gets 409)
            r_win = await client.post(
                "/api/cart/reserve",
                json={"store_id": "eval-store-1", "product_id": "eval-prod-1", "qty": 1},
                headers={"Authorization": f"Bearer {users[0]['token']}"},
            )
            assert r_win.status_code == 200
            res_id = r_win.json()["reservation_id"]

            r_lose = await client.post(
                "/api/cart/reserve",
                json={"store_id": "eval-store-1", "product_id": "eval-prod-1", "qty": 1},
                headers={"Authorization": f"Bearer {users[1]['token']}"},
            )
            assert r_lose.status_code == 409

            # 4. POST /api/checkout with Idempotency-Key
            r_co = await client.post(
                "/api/checkout",
                json={"reservation_id": res_id},
                headers={"Authorization": f"Bearer {users[0]['token']}", "Idempotency-Key": "grader-idem-1"},
            )
            assert r_co.status_code == 200
            order_id = r_co.json()["id"]
            assert "status" in r_co.json()

            # 5. POST /api/payments/webhook with exact HMAC signature
            raw_body = json.dumps({"order_id": order_id, "status": "succeeded", "event_id": "evt_grader_1"}).encode("utf-8")
            ts = int(time.time())
            sig = compute_webhook_signature("whsec_aiopen_r2_test", ts, raw_body)
            r_wh = await client.post(
                "/api/payments/webhook",
                content=raw_body,
                headers={"X-Signature": sig, "Content-Type": "application/json"},
            )
            assert r_wh.status_code == 200

            # 6. GET /api/orders/:id -> CONFIRMED (authenticated as order owner)
            r_ord = await client.get(
                f"/api/orders/{order_id}",
                headers={"Authorization": f"Bearer {users[0]['token']}"},
            )
            assert r_ord.status_code == 200
            assert r_ord.json()["status"] == "CONFIRMED"
        reset_db_singleton(None)
