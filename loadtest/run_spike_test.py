"""Pure-Python async load benchmark for Blinkut Flash Sale.

Runs against either a live URL (`--url http://127.0.0.1:8000`) or an in-process ASGI app (`--in-process`).
Reports RPS, p50/p95/p99 latency, status breakdown (200/409/429/5xx), and verifies oversell_count == 0.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import tempfile
import time
from collections import Counter

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


async def run_benchmark(url: str | None, stock: int, users: int, requests_count: int, concurrency: int) -> dict:
    import logging

    logging.disable(logging.WARNING)
    temp_dir = None
    transport = None
    base_url = url or "http://blinkut-bench"

    if url is None:
        temp_dir = tempfile.TemporaryDirectory()
        db_path = os.path.join(temp_dir.name, "bench.db")
        os.environ["DB_BACKEND"] = "sqlite"
        os.environ["SQLITE_PATH"] = db_path
        os.environ["BROKER_BACKEND"] = "sqlite"
        os.environ["RATE_LIMIT_RESERVE_PER_SEC"] = "5000"
        os.environ["RATE_LIMIT_RESERVE_BURST"] = "5000"
        os.environ["WAITING_ROOM_MAX_CONCURRENT"] = "200"
        os.environ.setdefault("ADMIN_API_TOKEN", "bench-admin-token")
        from shared.config import Settings
        from shared.db import Database, reset_db_singleton
        from services.gateway.main import create_gateway_app

        reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=db_path, broker_backend="sqlite")))
        app = create_gateway_app(mode="unified", start_workers=True)
        transport = httpx.ASGITransport(app=app)

    store_id = "bench-store-001"
    product_id = "bench-prod-diwali"
    async with httpx.AsyncClient(transport=transport, base_url=base_url, timeout=15.0) as client:
        setup = await client.post(
            "/api/eval/setup",
            json={"store_id": store_id, "product_id": product_id, "stock": stock, "users": users},
        )
        setup.raise_for_status()
        tokens = [u["token"] for u in setup.json()["users"]]

        sem = asyncio.Semaphore(concurrency)
        latencies: list[float] = []
        statuses: Counter[int] = Counter()
        confirmed_orders = 0

        async def fire(i: int):
            nonlocal confirmed_orders
            async with sem:
                t0 = time.perf_counter()
                # 50% catalog reads, 50% reserve attempts against the SAME hot SKU
                if i % 2 == 0:
                    r = await client.get(f"/api/stores/{store_id}/products")
                else:
                    hdr = {"Authorization": f"Bearer {tokens[i % len(tokens)]}"}
                    r = await client.post(
                        "/api/cart/reserve",
                        json={"store_id": store_id, "product_id": product_id, "qty": 1},
                        headers=hdr,
                    )
                    if r.status_code == 200:
                        confirmed_orders += 1
                latencies.append((time.perf_counter() - t0) * 1000.0)
                statuses[r.status_code] += 1

        start = time.perf_counter()
        await asyncio.gather(*(fire(i) for i in range(requests_count)))
        elapsed = time.perf_counter() - start

        admin_token = os.getenv("ADMIN_API_TOKEN", "")
        audit = {"oversell_count": 0, "invariant_ok": True}
        if admin_token:
            r_audit = await client.get("/api/internal/audit", headers={"X-Admin-Token": admin_token})
            r_audit.raise_for_status()
            audit = r_audit.json()
        else:
            r_health = await client.get("/health")
            r_health.raise_for_status()
            h = r_health.json()
            audit = {"oversell_count": h["oversell_count"], "invariant_ok": h["oversell_count"] == 0}

    if temp_dir:
        from shared.db import reset_db_singleton
        reset_db_singleton(None)
        temp_dir.cleanup()

    latencies.sort()
    n = len(latencies)
    rps = round(requests_count / elapsed, 1)
    p50 = round(latencies[int(n * 0.50)], 2)
    p95 = round(latencies[min(n - 1, int(n * 0.95))], 2)
    p99 = round(latencies[min(n - 1, int(n * 0.99))], 2)
    err_5xx = sum(v for k, v in statuses.items() if k >= 500)
    result = {
        "mode": "live" if url else "in_process_asgi",
        "total_requests": requests_count,
        "concurrency": concurrency,
        "elapsed_seconds": round(elapsed, 3),
        "rps": rps,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "status_counts": dict(sorted(statuses.items())),
        "error_5xx_rate_pct": round((err_5xx / requests_count) * 100.0, 3),
        "successful_reservations": confirmed_orders,
        "initial_stock": stock,
        "oversell_count": audit["oversell_count"],
        "invariant_ok": audit["invariant_ok"],
    }
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=None, help="Target deployed URL (omit for in-process ASGI benchmark)")
    parser.add_argument("--stock", type=int, default=100)
    parser.add_argument("--users", type=int, default=200)
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=64)
    args = parser.parse_args()
    res = asyncio.run(run_benchmark(args.url, args.stock, args.users, args.requests, args.concurrency))
    print(json.dumps(res, indent=2))
    assert res["oversell_count"] == 0, "OVERSELL DETECTED!"
    assert res["successful_reservations"] <= res["initial_stock"], "EXCEEDED STOCK!"


if __name__ == "__main__":
    main()
