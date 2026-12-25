from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import Depends, FastAPI, HTTPException, Response, status

from services.catalog.consumer import CatalogProjector, VersionedCache
from shared.auth import require_admin
from shared.broker import get_broker
from shared.config import get_settings
from shared.db import get_db
from shared.logging_obs import ObservabilityMiddleware, get_logger, log_event, metrics_response, set_db_log_sink
from shared.seed_data import haversine_km

logger = get_logger("catalog")


async def _consumer_loop(projector: CatalogProjector, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.to_thread(projector.poll_once, "catalog-worker-1", 100)
        except Exception as exc:
            log_event(logger, logging.ERROR, "catalog_consumer_loop_error", error=str(exc))
        await asyncio.sleep(0.05)


def create_catalog_app(start_consumer: bool = True) -> FastAPI:
    settings = get_settings()
    db = get_db()
    db.seed_reference_data()
    set_db_log_sink(db.write_log)
    broker = get_broker(db)
    redis_client = broker._redis if broker.backend == "redis" else None
    cache = VersionedCache(ttl_seconds=settings.cache_ttl_seconds, redis_client=redis_client)
    projector = CatalogProjector(db, broker, cache)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        task: Optional[asyncio.Task[Any]] = None
        if start_consumer:
            task = asyncio.create_task(_consumer_loop(projector, stop_event))
        yield
        stop_event.set()
        if task:
            await task

    app = FastAPI(title="Blinkut Catalog & Read Service", version="1.0.0", lifespan=lifespan)
    app.state.projector = projector
    app.state.cache = cache
    app.add_middleware(ObservabilityMiddleware, service_name="catalog")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        lag = broker.consumer_lag(CatalogProjector.CONSUMER_GROUP)
        return {"status": "ok", "service": "catalog", "consumer_lag": lag, "broker": broker.backend}

    @app.get("/metrics")
    async def metrics():
        return metrics_response()

    @app.get("/api/stores")
    async def list_stores() -> dict[str, Any]:
        stores = db.fetchall("SELECT * FROM stores ORDER BY id ASC")
        return {"stores": stores, "count": len(stores)}

    @app.get("/api/stores/{store_id}/products")
    async def get_store_products(store_id: str, response: Response) -> dict[str, Any]:
        cache_key = f"store:{store_id}:products"
        cached, cache_state = cache.get(cache_key)
        if cached is not None:
            response.headers["X-Cache"] = cache_state
            response.headers["X-Read-Model"] = "cqrs"
            return cached

        rows = db.fetchall(
            """
            SELECT store_id, product_id, name, category, price_cents, flash_sale,
                   available_stock, reserved_stock, confirmed_stock, version, sold_last_minute, updated_at
            FROM catalog_read_model
            WHERE store_id = ?
            ORDER BY flash_sale DESC, product_id ASC
            """,
            (store_id,),
        )
        products = [
            {
                **r,
                "id": r["product_id"],
                "flash_sale": bool(r["flash_sale"]),
                "waiting_room_enabled": bool(r["flash_sale"]) and settings.waiting_room_enabled,
                "sold_out": int(r["available_stock"]) <= 0,
            }
            for r in rows
        ]
        payload = {
            "store_id": store_id,
            "products": products,
            "count": len(products),
            "served_at": time.time(),
            "source": "cqrs_read_model",
        }
        cache.set(cache_key, payload)
        response.headers["X-Cache"] = cache_state
        response.headers["X-Read-Model"] = "cqrs"
        return payload

    # BONUS: Nearest-store fulfillment lookup
    @app.get("/api/stores/{store_id}/nearest-stock/{product_id}")
    async def nearest_stock(store_id: str, product_id: str, min_qty: int = 1) -> dict[str, Any]:
        origin = db.fetchone("SELECT * FROM stores WHERE id = ?", (store_id,))
        if not origin:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Store {store_id} not found")

        candidates = db.fetchall(
            """
            SELECT s.id AS store_id, s.name, s.city, s.lat, s.lon,
                   c.available_stock, c.version
            FROM catalog_read_model c
            JOIN stores s ON s.id = c.store_id
            WHERE c.product_id = ? AND c.available_stock >= ? AND s.id != ?
            """,
            (product_id, min_qty, store_id),
        )
        ranked = []
        for cand in candidates:
            dist = haversine_km(float(origin["lat"]), float(origin["lon"]), float(cand["lat"]), float(cand["lon"]))
            ranked.append({**cand, "distance_km": dist})
        ranked.sort(key=lambda x: (x["distance_km"], -int(x["available_stock"])))
        return {
            "origin_store_id": store_id,
            "product_id": product_id,
            "min_qty": min_qty,
            "recommended_store": ranked[0] if ranked else None,
            "alternatives": ranked[:5],
        }

    # BONUS: Restock velocity suggestions
    @app.get("/api/analytics/restock-suggestions")
    async def restock_suggestions(threshold_minutes: float = 30.0) -> dict[str, Any]:
        now = time.time()
        rows = db.fetchall(
            """
            SELECT c.store_id, c.product_id, c.name, c.available_stock, c.reserved_stock,
                   c.confirmed_stock,
                   COALESCE((
                       SELECT SUM(se.qty)
                       FROM sales_events se
                       WHERE se.store_id = c.store_id AND se.product_id = c.product_id AND se.sold_at >= ?
                   ), 0) AS sold_last_5m
            FROM catalog_read_model c
            ORDER BY c.available_stock ASC
            """,
            (now - 300.0,),
        )
        suggestions = []
        for r in rows:
            sold_5m = int(r["sold_last_5m"])
            avail = int(r["available_stock"])
            velocity_per_min = round(sold_5m / 5.0, 2)
            # Include low-stock alerts even if velocity is still ramping up
            eta_min = round(avail / velocity_per_min, 1) if velocity_per_min > 0 else (0.0 if avail == 0 else None)
            if avail == 0 or (eta_min is not None and eta_min <= threshold_minutes) or avail <= 15:
                urgency = "CRITICAL" if avail == 0 or (eta_min is not None and eta_min < 5) else "HIGH" if avail <= 10 else "MEDIUM"
                recommended_qty = max(100, int(velocity_per_min * 60)) if velocity_per_min > 0 else 100
                suggestions.append(
                    {
                        "store_id": r["store_id"],
                        "product_id": r["product_id"],
                        "name": r["name"],
                        "available_stock": avail,
                        "sold_last_5m": sold_5m,
                        "velocity_per_min": velocity_per_min,
                        "est_stockout_minutes": eta_min,
                        "urgency": urgency,
                        "recommended_restock_qty": recommended_qty,
                    }
                )
        suggestions.sort(key=lambda x: (0 if x["urgency"] == "CRITICAL" else 1 if x["urgency"] == "HIGH" else 2, x["available_stock"]))
        return {"suggestions": suggestions[:25], "count": len(suggestions), "generated_at": now}

    @app.post("/internal/replay")
    async def replay_read_model(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return await asyncio.to_thread(projector.rebuild_from_events)

    return app


app = create_catalog_app()
