from __future__ import annotations

import os
import tempfile

import pytest
from httpx import ASGITransport, AsyncClient

from services.aiops.mcp_server import handle_rpc
from shared.config import Settings
from shared.db import Database, reset_db_singleton


@pytest.mark.asyncio
async def test_aiops_copilot_mcp_and_bonus_features(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "aiops.db")
        monkeypatch.setenv("DB_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", db_path)
        monkeypatch.setenv("ADMIN_API_TOKEN", "test-admin-secret")
        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path)))

        from services.gateway.main import create_gateway_app

        app = create_gateway_app(mode="unified", start_workers=False)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            admin_hdr = {"X-Admin-Token": "test-admin-secret"}
            # Simulate 20:03 checkout spike & ask AI Ops Copilot (admin-protected)
            sim = await client.post("/api/aiops/simulate-incident", headers=admin_hdr)
            assert sim.status_code == 200
            ask = (await client.post("/api/aiops/ask", json={"question": "Why did checkout errors spike at 20:03?"}, headers=admin_hdr)).json()
            assert "20:03" in ask["window"]
            assert ask["evidence"]["error_event_count"] >= 4
            assert "cid-spike-2003" in ask["answer"]

            # MCP server protocol check
            tools = handle_rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            assert any(t["name"] == "query_incident" for t in tools["result"]["tools"])
            call = handle_rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "audit_inventory_invariants", "arguments": {}}})
            assert '"oversell_count": 0' in call["result"]["content"][0]["text"]

            # Bonus: nearest-store fulfillment (store-001 has 0 units of prod-sweets-box)
            nearest = (await client.get("/api/stores/store-001/nearest-stock/prod-sweets-box")).json()
            assert nearest["recommended_store"] is not None
            assert nearest["recommended_store"]["available_stock"] > 0

            # Bonus: restock velocity suggestions
            restock = (await client.get("/api/analytics/restock-suggestions")).json()
            assert restock["count"] >= 1
            assert restock["suggestions"][0]["urgency"] == "CRITICAL"
        reset_db_singleton(None)
