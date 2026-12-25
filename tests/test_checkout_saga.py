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
async def test_checkout_saga_idempotency_webhook_and_compensation(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "saga.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        monkeypatch.setenv("BROKER_BACKEND", "sqlite")
        monkeypatch.setenv("ENABLE_EVAL_SETUP", "true")
        monkeypatch.setenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        monkeypatch.setenv("ADMIN_API_TOKEN", "test-admin-secret")
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path, broker_backend="sqlite")))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            setup = (await client.post("/api/eval/setup", json={"store_id": "s1", "product_id": "p1", "stock": 2, "users": 2})).json()
            u1_hdr = {"Authorization": f"Bearer {setup['users'][0]['token']}"}
            u2_hdr = {"Authorization": f"Bearer {setup['users'][1]['token']}"}

            # User 1 reserves & checks out with Idempotency-Key
            res1 = (await client.post("/api/cart/reserve", json={"store_id": "s1", "product_id": "p1", "qty": 1}, headers=u1_hdr)).json()
            co1 = await client.post("/api/checkout", json={"reservation_id": res1["reservation_id"]}, headers={**u1_hdr, "Idempotency-Key": "k-1"})
            co1_replay = await client.post("/api/checkout", json={"reservation_id": res1["reservation_id"]}, headers={**u1_hdr, "Idempotency-Key": "k-1"})
            assert co1.status_code == 200
            assert co1.json()["id"] == co1_replay.json()["id"]
            assert co1_replay.json()["idempotent_replay"] is True

            # Reusing same Idempotency-Key with different payload -> 409
            bad_reuse = await client.post("/api/checkout", json={"reservation_id": "res_other"}, headers={**u1_hdr, "Idempotency-Key": "k-1"})
            assert bad_reuse.status_code == 409

            order_id = co1.json()["id"]
            raw = json.dumps({"event_id": "wh-ok-1", "order_id": order_id, "status": "succeeded"}).encode("utf-8")

            # Invalid webhook signature -> 401
            bad_sig = await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": "t=123,v1=deadbeef", "Content-Type": "application/json"})
            assert bad_sig.status_code == 401

            # Valid webhook confirms order
            sig = compute_webhook_signature("whsec_aiopen_r2_test", int(time.time()), raw)
            wh1 = await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig, "Content-Type": "application/json"})
            assert wh1.status_code == 200
            assert (await client.get(f"/api/orders/{order_id}", headers=u1_hdr)).json()["status"] == "CONFIRMED"

            # Duplicate webhook is ignored idempotently
            wh_dup = await client.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig, "Content-Type": "application/json"})
            assert wh_dup.status_code == 200
            assert wh_dup.json()["status"] == "duplicate_ignored"

            # User 2 reserves, payment fails -> compensation releases stock back to pool!
            res2 = (await client.post("/api/cart/reserve", json={"store_id": "s1", "product_id": "p1", "qty": 1}, headers=u2_hdr)).json()
            co2 = (await client.post("/api/checkout", json={"reservation_id": res2["reservation_id"]}, headers={**u2_hdr, "Idempotency-Key": "k-2"})).json()
            raw_fail = json.dumps({"event_id": "wh-fail-1", "order_id": co2["id"], "status": "failed", "reason": "insufficient_funds"}).encode("utf-8")
            sig_fail = compute_webhook_signature("whsec_aiopen_r2_test", int(time.time()), raw_fail)
            wh_fail = await client.post("/api/payments/webhook", content=raw_fail, headers={"X-Signature": sig_fail, "Content-Type": "application/json"})
            assert wh_fail.status_code == 200
            assert wh_fail.json()["order_status"] == "FAILED"
            assert (await client.get(f"/api/orders/{co2['id']}", headers=u2_hdr)).json()["status"] == "FAILED"

            # Released unit is now available to reserve again!
            res3 = await client.post("/api/cart/reserve", json={"store_id": "s1", "product_id": "p1", "qty": 1}, headers=u2_hdr)
            assert res3.status_code == 200
            audit = (await client.get("/api/internal/audit", headers={"X-Admin-Token": "test-admin-secret"})).json()
            assert audit["oversell_count"] == 0
        reset_db_singleton(None)
