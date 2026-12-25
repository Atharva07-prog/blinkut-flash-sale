from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response, status
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel

from services.aiops.main import analyze_incident, seed_incident_2003
from services.catalog.consumer import CatalogProjector, VersionedCache
from services.checkout.mock_payment import MockPaymentProvider
from services.checkout.saga import CheckoutSaga, SagaError
from services.gateway.protection import CircuitBreaker, FlashWaitingRoom, TokenBucketRateLimiter
from services.inventory.repository import (
    InvalidReservationStateError,
    InventoryRepository,
    ReservationNotFoundError,
    SoldOutError,
)
from services.notification.main import CONSUMER_GROUP as NOTIF_GROUP, NotificationWorker
from shared.auth import (
    issue_user_token,
    require_admin,
    require_user,
    require_user_or_admin,
    verify_webhook_signature,
)
from shared.broker import get_broker
from shared.config import get_settings
from shared.db import get_db
from shared.logging_obs import (
    INVENTORY_RESERVATIONS_TOTAL,
    ObservabilityMiddleware,
    correlation_id_var,
    get_logger,
    log_event,
    metrics_response,
    set_db_log_sink,
    telemetry,
)
from shared.schemas import build_event
from shared.seed_data import haversine_km

logger = get_logger("gateway")
STATIC_DIR = Path(__file__).parent / "static"


class ReserveRequest(BaseModel):
    store_id: str
    product_id: str
    qty: int = 1


class CheckoutRequest(BaseModel):
    reservation_id: str
    simulate_failure: Optional[bool] = None
    auto_webhook: Optional[bool] = None
    webhook_delay_ms: Optional[int] = None


class EvalSetupRequest(BaseModel):
    store_id: str
    product_id: str
    stock: int
    users: Any = 1


class AskRequest(BaseModel):
    question: str


class ReplayRequest(BaseModel):
    dlq_id: Optional[int] = None


class SpikeConfigRequest(BaseModel):
    waiting_room_enabled: Optional[bool] = None
    waiting_room_max_concurrent: Optional[int] = None
    rate_limit_reserve_per_sec: Optional[float] = None
    rate_limit_reserve_burst: Optional[int] = None


class AuthTokenRequest(BaseModel):
    user_id: str


_http_clients: dict[tuple[Any, float], httpx.AsyncClient] = {}


@contextlib.asynccontextmanager
async def _pooled_client(timeout: float):
    """Reuse one client per event loop and timeout; building one per request blocks the loop."""
    key = (asyncio.get_running_loop(), float(timeout))
    client = _http_clients.get(key)
    if client is None:
        client = _http_clients[key] = httpx.AsyncClient(timeout=timeout)
    yield client


def create_gateway_app(mode: Optional[str] = None, start_workers: bool = True) -> FastAPI:
    """Creates the Blinkut API Gateway.

    Modes:
    - `unified` (default): Hosts all 6 service modules behind clean domain boundaries & shared DB/broker,
      running background outbox relay, TTL sweeper, catalog CQRS consumer, and notification worker.
      Ideal for single-container cloud deploys (Render/Railway/Fly) and zero-setup local runs.
    - `proxy`: Forwards requests over HTTP to independent microservice containers (`docker-compose`/Helm).
    """
    settings = get_settings()
    run_mode = (mode or os.getenv("GATEWAY_MODE", "unified")).lower()

    db = get_db()
    db.seed_reference_data()
    set_db_log_sink(db.write_log)
    broker = get_broker(db)
    redis_client = broker._redis if broker.backend == "redis" else None

    reserve_limiter = TokenBucketRateLimiter(settings.rate_limit_reserve_per_sec, settings.rate_limit_reserve_burst)
    catalog_limiter = TokenBucketRateLimiter(settings.rate_limit_catalog_per_sec, int(settings.rate_limit_catalog_per_sec * 2))
    waiting_room = FlashWaitingRoom(
        max_concurrent=settings.waiting_room_max_concurrent,
        max_queue=settings.waiting_room_max_queue,
        enabled=settings.waiting_room_enabled,
    )
    inv_cb = CircuitBreaker("inventory", failure_threshold=5, reset_timeout_s=10.0)
    checkout_cb = CircuitBreaker("checkout", failure_threshold=5, reset_timeout_s=10.0)

    # Unified-mode domain services
    inv_repo = InventoryRepository(db, broker)
    cache = VersionedCache(ttl_seconds=settings.cache_ttl_seconds, redis_client=redis_client)
    catalog_projector = CatalogProjector(db, broker, cache)
    notif_worker = NotificationWorker(db, broker)
    payment_provider = MockPaymentProvider()

    async def _get_res_local(res_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(inv_repo.get_reservation, res_id)

    async def _confirm_res_local(res_id: str, order_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(inv_repo.confirm, res_id, order_id)

    async def _release_res_local(res_id: str, reason: str) -> dict[str, Any]:
        return await asyncio.to_thread(inv_repo.release, res_id, reason, False)

    saga = CheckoutSaga(db, broker, _get_res_local, _confirm_res_local, _release_res_local)

    # Ensure there is a realistic initial baseline if catalog is freshly created
    def _flush_and_project() -> None:
        inv_repo.publish_pending_outbox(200)
        saga.publish_pending_outbox(200)
        catalog_projector.poll_once("catalog-worker-1", 200)
        notif_worker.poll_once("notif-worker-1", 100)

    async def _unified_workers(stop_event: asyncio.Event) -> None:
        last_sweep = 0.0
        while not stop_event.is_set():
            try:
                await asyncio.to_thread(_flush_and_project)
                now = asyncio.get_running_loop().time()
                if now - last_sweep >= settings.ttl_sweep_interval_seconds:
                    await asyncio.to_thread(inv_repo.sweep_expired_reservations, 100)
                    last_sweep = now
            except Exception as exc:
                log_event(logger, logging.ERROR, "unified_worker_error", error=str(exc))
            await asyncio.sleep(settings.outbox_poll_interval_seconds)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        task: Optional[asyncio.Task[Any]] = None
        if run_mode == "unified" and start_workers:
            task = asyncio.create_task(_unified_workers(stop_event))
        yield
        stop_event.set()
        if task:
            await task

    app = FastAPI(
        title="Blinkut Flash Sale API Gateway",
        version="1.0.0",
        description="Zero-oversell festival flash-sale architecture: Gateway, Catalog CQRS, Inventory, Checkout Saga, Notification Worker, AI Ops Copilot.",
        lifespan=lifespan,
    )
    app.state.inv_repo = inv_repo
    app.state.saga = saga
    app.state.catalog_projector = catalog_projector
    app.state.cache = cache
    app.state.notif_worker = notif_worker
    app.state.reserve_limiter = reserve_limiter
    app.state.waiting_room = waiting_room
    app.state.inv_cb = inv_cb
    app.state.broker = broker
    app.state.db = db
    app.add_middleware(ObservabilityMiddleware, service_name="gateway")

    def _shed_response(reason: str, retry_after: int) -> JSONResponse:
        INVENTORY_RESERVATIONS_TOTAL.labels(outcome="shed").inc()
        log_event(logger, logging.WARNING, "request_load_shed", reason=reason, retry_after=retry_after)
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={"detail": reason, "retry_after": retry_after},
            headers={"Retry-After": str(retry_after)},
        )

    async def _handle_raw_webhook(raw_body: bytes, x_signature: Optional[str]) -> dict[str, Any]:
        s = get_settings()
        valid, err = verify_webhook_signature(
            s.payment_webhook_secret,
            x_signature,
            raw_body,
            tolerance_seconds=s.webhook_tolerance_seconds,
        )
        if not valid:
            log_event(logger, logging.WARNING, "webhook_signature_rejected", reason=err)
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=err)

        if run_mode == "proxy":
            async with _pooled_client(5.0) as client:
                r = await client.post(
                    f"{settings.checkout_service_url}/api/payments/webhook",
                    content=raw_body,
                    headers={"X-Signature": x_signature or "", "Content-Type": "application/json", "X-Correlation-ID": correlation_id_var.get("-")},
                )
                if r.status_code >= 400:
                    raise HTTPException(status_code=r.status_code, detail=r.text)
                return r.json()

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Invalid JSON body") from exc
        try:
            result = await saga.process_payment_webhook(payload)
            await asyncio.to_thread(_flush_and_project)
            return result
        except SagaError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    # --- Dashboard UI ---
    @app.get("/", include_in_schema=False)
    async def index() -> Response:
        html_path = STATIC_DIR / "index.html"
        if html_path.exists():
            return FileResponse(html_path)
        return HTMLResponse("<h1>Blinkut Flash Sale API</h1><p>Visit <a href='/docs'>/docs</a></p>")

    # --- Health & Metrics ---
    @app.get("/health")
    async def health() -> dict[str, Any]:
        audit = inv_repo.audit_invariants()
        return {
            "status": "ok",
            "mode": run_mode,
            "db": db.backend,
            "broker": broker.backend,
            "oversell_count": audit["oversell_count"],
            "waiting_room": waiting_room.stats(),
            "circuit_breakers": [inv_cb.status(), checkout_cb.status()],
        }

    @app.get("/metrics")
    async def metrics():
        broker.update_metrics([CatalogProjector.CONSUMER_GROUP, NOTIF_GROUP])
        inv_repo.audit_invariants()
        return metrics_response()

    @app.post("/api/auth/token")
    async def issue_token(
        payload: AuthTokenRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, str]:
        return {"user_id": payload.user_id, "token": issue_user_token(payload.user_id)}

    # --- REQUIRED HOOK 1: POST /api/eval/setup ---
    @app.post("/api/eval/setup")
    async def eval_setup(payload: EvalSetupRequest) -> dict[str, Any]:
        s = get_settings()
        if not s.enable_eval_setup:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Eval setup hook disabled")

        if run_mode == "proxy":
            async with _pooled_client(10.0) as client:
                r = await client.post(
                    f"{settings.inventory_service_url}/api/eval/setup",
                    json=payload.model_dump(),
                    headers={"X-Correlation-ID": correlation_id_var.get("-")},
                )
                if r.status_code >= 400:
                    raise HTTPException(status_code=r.status_code, detail=r.text)
                return r.json()

        seed = await asyncio.to_thread(inv_repo.seed_stock, payload.store_id, payload.product_id, payload.stock)
        # Immediately publish outbox & project into catalog read model so subsequent reads are fresh
        await asyncio.to_thread(_flush_and_project)
        cache.invalidate(f"store:{payload.store_id}:products")

        users_out: list[dict[str, str]] = []
        if isinstance(payload.users, int):
            for i in range(1, max(0, payload.users) + 1):
                uid = f"user-{i}"
                users_out.append({"id": uid, "token": issue_user_token(uid)})
        elif isinstance(payload.users, list):
            for entry in payload.users:
                uid = str(entry["id"] if isinstance(entry, dict) else entry)
                users_out.append({"id": uid, "token": issue_user_token(uid)})
        return {"users": users_out, "seeded": seed}

    # --- REQUIRED CONTRACT: GET /api/stores/:storeId/products ---
    @app.get("/api/stores")
    async def list_stores() -> dict[str, Any]:
        stores = db.fetchall("SELECT * FROM stores ORDER BY id ASC")
        return {"stores": stores, "count": len(stores)}

    @app.get("/api/stores/{store_id}/products")
    async def get_store_products(store_id: str, response: Response) -> dict[str, Any]:
        allowed, retry_after = catalog_limiter.allow(f"catalog:{store_id}")
        if not allowed:
            return _shed_response("Catalog rate limit exceeded", retry_after)  # type: ignore

        if run_mode == "proxy":
            try:
                async with _pooled_client(2.0) as client:
                    r = await client.get(
                        f"{settings.catalog_service_url}/api/stores/{store_id}/products",
                        headers={"X-Correlation-ID": correlation_id_var.get("-")},
                    )
                    response.headers["X-Cache"] = r.headers.get("X-Cache", "PASS")
                    response.headers["X-Catalog-Degraded"] = "false"
                    return r.json()
            except Exception as exc:
                log_event(logger, logging.WARNING, "catalog_proxy_degraded", store_id=store_id, error=str(exc))

        cache_key = f"store:{store_id}:products"
        cached, cache_state = cache.get(cache_key)
        if cached is not None:
            response.headers["X-Cache"] = cache_state
            response.headers["X-Catalog-Degraded"] = str(not inv_cb.allow_request()).lower()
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
                "waiting_room_enabled": bool(r["flash_sale"]) and waiting_room.enabled,
                "sold_out": int(r["available_stock"]) <= 0,
            }
            for r in rows
        ]
        result = {
            "store_id": store_id,
            "products": products,
            "count": len(products),
            "served_at": time.time(),
            "source": "cqrs_read_model",
            "inventory_circuit": inv_cb.status()["state"],
        }
        cache.set(cache_key, result)
        response.headers["X-Cache"] = cache_state
        response.headers["X-Catalog-Degraded"] = str(not inv_cb.allow_request()).lower()
        return result

    # --- BONUS: Nearest-store fulfillment ---
    @app.get("/api/stores/{store_id}/nearest-stock/{product_id}")
    async def nearest_stock(store_id: str, product_id: str, min_qty: int = 1) -> dict[str, Any]:
        origin = db.fetchone("SELECT * FROM stores WHERE id = ?", (store_id,))
        if not origin:
            raise HTTPException(status_code=404, detail=f"Store {store_id} not found")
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
        ranked = [
            {**c, "distance_km": haversine_km(float(origin["lat"]), float(origin["lon"]), float(c["lat"]), float(c["lon"]))}
            for c in candidates
        ]
        ranked.sort(key=lambda x: (x["distance_km"], -int(x["available_stock"])))
        return {
            "origin_store_id": store_id,
            "product_id": product_id,
            "min_qty": min_qty,
            "recommended_store": ranked[0] if ranked else None,
            "alternatives": ranked[:5],
        }

    # --- BONUS: Restock velocity suggestions ---
    @app.get("/api/analytics/restock-suggestions")
    async def restock_suggestions(threshold_minutes: float = 30.0) -> dict[str, Any]:
        now = time.time()
        rows = db.fetchall(
            """
            SELECT c.store_id, c.product_id, c.name, c.available_stock, c.reserved_stock, c.confirmed_stock,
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
            velocity = round(sold_5m / 5.0, 2)
            eta = round(avail / velocity, 1) if velocity > 0 else (0.0 if avail == 0 else None)
            if avail == 0 or (eta is not None and eta <= threshold_minutes) or avail <= 15:
                urgency = "CRITICAL" if avail == 0 or (eta is not None and eta < 5) else "HIGH" if avail <= 10 else "MEDIUM"
                suggestions.append(
                    {
                        "store_id": r["store_id"],
                        "product_id": r["product_id"],
                        "name": r["name"],
                        "available_stock": avail,
                        "sold_last_5m": sold_5m,
                        "velocity_per_min": velocity,
                        "est_stockout_minutes": eta,
                        "urgency": urgency,
                        "recommended_restock_qty": max(100, int(velocity * 60)) if velocity > 0 else 100,
                    }
                )
        suggestions.sort(key=lambda x: (0 if x["urgency"] == "CRITICAL" else 1 if x["urgency"] == "HIGH" else 2, x["available_stock"]))
        return {"suggestions": suggestions[:25], "count": len(suggestions), "generated_at": now}

    # --- REQUIRED HOOK 2: POST /api/cart/reserve ---
    @app.post("/api/cart/reserve")
    async def reserve_cart(
        payload: ReserveRequest,
        user: dict[str, Any] = Depends(require_user),
    ) -> Response:
        # 1. Rate limiting
        allowed, retry_after = reserve_limiter.allow("reserve:global")
        if not allowed:
            return _shed_response("Rate limit exceeded; please retry shortly", retry_after)

        # 2. Flash waiting room admission control
        entered, wr_retry = waiting_room.try_enter()
        if not entered:
            return _shed_response("Flash sale waiting room full; backpressure active", wr_retry)

        # 3. Circuit breaker check (keeps system responsive when inventory is degraded)
        if not inv_cb.allow_request():
            waiting_room.exit()
            return _shed_response("Inventory service circuit breaker open", 2)

        try:
            if run_mode == "proxy":
                async with _pooled_client(settings.inventory_timeout_seconds) as client:
                    r = await client.post(
                        f"{settings.inventory_service_url}/api/cart/reserve",
                        json=payload.model_dump(),
                        headers={
                            "Authorization": f"Bearer {issue_user_token(str(user['sub']))}",
                            "X-Correlation-ID": correlation_id_var.get("-"),
                        },
                    )
                    if r.status_code < 500:
                        inv_cb.record_success()
                    else:
                        inv_cb.record_failure()
                    return JSONResponse(status_code=r.status_code, content=r.json())

            result = await asyncio.to_thread(
                inv_repo.reserve, payload.store_id, payload.product_id, payload.qty, str(user["sub"])
            )
            inv_cb.record_success()
            return JSONResponse(status_code=200, content=result)
        except SoldOutError as exc:
            inv_cb.record_success()
            return JSONResponse(status_code=409, content={"detail": str(exc)})
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"detail": str(exc)})
        except Exception as exc:
            inv_cb.record_failure()
            log_event(logger, logging.ERROR, "reserve_failed", error=str(exc))
            return JSONResponse(status_code=503, content={"detail": "Inventory temporarily unavailable"})
        finally:
            waiting_room.exit()

    # --- REQUIRED HOOK 3: POST /api/checkout ---
    @app.post("/api/checkout")
    async def checkout(
        payload: CheckoutRequest,
        user: dict[str, Any] = Depends(require_user),
        idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Idempotency-Key header is required")

        if run_mode == "proxy":
            async with _pooled_client(5.0) as client:
                r = await client.post(
                    f"{settings.checkout_service_url}/api/checkout",
                    json=payload.model_dump(),
                    headers={
                        "Authorization": f"Bearer {issue_user_token(str(user['sub']))}",
                        "Idempotency-Key": idempotency_key,
                        "X-Correlation-ID": correlation_id_var.get("-"),
                    },
                )
                if r.status_code >= 400:
                    raise HTTPException(status_code=r.status_code, detail=r.text)
                return r.json()

        intent = payment_provider.create_payment_intent(
            order_id="pending",
            amount_cents=0,
            user_id=str(user["sub"]),
            simulate_failure=payload.simulate_failure,
        )
        try:
            resp, _code, replayed = await saga.initiate_checkout(
                user_id=str(user["sub"]),
                reservation_id=payload.reservation_id,
                idempotency_key=idempotency_key,
                payment_id=intent["payment_id"],
            )
        except SagaError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

        await asyncio.to_thread(_flush_and_project)
        should_auto = payload.auto_webhook if payload.auto_webhook is not None else settings.mock_payment_auto_webhook
        if should_auto and not replayed and resp["status"] == "PENDING_PAYMENT":
            asyncio.create_task(
                payment_provider.schedule_webhook_delivery(
                    _handle_raw_webhook,
                    order_id=resp["id"],
                    payment_id=intent["payment_id"],
                    succeeded=not intent["will_fail"],
                    delay_ms=payload.webhook_delay_ms,
                )
            )
        return resp

    # --- REQUIRED HOOK 4: POST /api/payments/webhook ---
    @app.post("/api/payments/webhook")
    async def payment_webhook(
        request: Request,
        x_signature: Optional[str] = Header(default=None, alias="X-Signature"),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        return await _handle_raw_webhook(raw_body, x_signature)

    # --- REQUIRED HOOK 5: GET /api/orders/:id ---
    @app.get("/api/orders/{order_id}")
    async def get_order(
        order_id: str,
        caller: dict[str, Any] = Depends(require_user_or_admin),
        authorization: Optional[str] = Header(default=None),
        x_admin_token: Optional[str] = Header(default=None, alias="X-Admin-Token"),
    ) -> dict[str, Any]:
        if run_mode == "proxy":
            fwd_headers = {"X-Correlation-ID": correlation_id_var.get("-")}
            if authorization:
                fwd_headers["Authorization"] = authorization
            if x_admin_token:
                fwd_headers["X-Admin-Token"] = x_admin_token
            async with _pooled_client(3.0) as client:
                r = await client.get(
                    f"{settings.checkout_service_url}/api/orders/{order_id}",
                    headers=fwd_headers,
                )
                if r.status_code >= 400:
                    raise HTTPException(status_code=r.status_code, detail=r.text)
                return r.json()
        order = await asyncio.to_thread(saga.get_order, order_id)
        if not order:
            raise HTTPException(status_code=404, detail="Order not found")
        if not caller.get("is_admin") and str(order["user_id"]) != str(caller["sub"]):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Not authorized to view this order")
        return order

    # --- Demo & Ops Console Endpoints (Admin-only) ---
    @app.post("/api/demo/trigger-webhook/{order_id}")
    async def demo_trigger_webhook(
        order_id: str,
        succeed: bool = True,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        order = saga.get_order(order_id)
        if not order:
            raise HTTPException(status_code=404, detail="Order not found")
        raw, sig = payment_provider.build_signed_webhook(
            order_id=order_id,
            payment_id=order.get("payment_id") or f"pay_{order_id}",
            succeeded=succeed,
        )
        return await _handle_raw_webhook(raw, sig)

    @app.get("/api/ops/overview")
    async def ops_overview(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        lag = broker.update_metrics([CatalogProjector.CONSUMER_GROUP, NOTIF_GROUP])
        audit = inv_repo.audit_invariants()
        snap = telemetry.snapshot()
        outbox_pending = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
        outbox_pub = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PUBLISHED'")
        orders_total = db.fetchone("SELECT COUNT(*) AS cnt FROM orders")
        orders_conf = db.fetchone("SELECT COUNT(*) AS cnt FROM orders WHERE status = 'CONFIRMED'")
        orders_fail = db.fetchone("SELECT COUNT(*) AS cnt FROM orders WHERE status = 'FAILED'")
        notif_cnt = db.fetchone("SELECT COUNT(*) AS cnt FROM notifications")
        recent_orders = db.fetchall("SELECT id, store_id, product_id, qty, status, created_at FROM orders ORDER BY created_at DESC LIMIT 10")
        return {
            "oversell_count": audit["oversell_count"],
            "checked_skus": audit["checked_rows"],
            "red_metrics": snap,
            "waiting_room": waiting_room.stats(),
            "circuit_breakers": [inv_cb.status(), checkout_cb.status()],
            "consumer_lag": lag["consumer_lag"],
            "dlq_depth": lag["dlq_depth"],
            "outbox": {
                "pending": int(outbox_pending["cnt"]) if outbox_pending else 0,
                "published": int(outbox_pub["cnt"]) if outbox_pub else 0,
            },
            "orders": {
                "total": int(orders_total["cnt"]) if orders_total else 0,
                "confirmed": int(orders_conf["cnt"]) if orders_conf else 0,
                "failed": int(orders_fail["cnt"]) if orders_fail else 0,
                "recent": recent_orders,
            },
            "notifications_sent": int(notif_cnt["cnt"]) if notif_cnt else 0,
        }

    @app.get("/api/ops/dlq")
    async def ops_list_dlq(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        items = broker.list_dlq()
        return {"dlq": items, "count": len(items)}

    @app.post("/api/ops/dlq/replay")
    async def ops_replay_dlq(
        payload: ReplayRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        res = await asyncio.to_thread(broker.replay_dlq, payload.dlq_id)
        await asyncio.to_thread(_flush_and_project)
        return res

    @app.post("/api/ops/dlq/inject-poison")
    async def ops_inject_poison(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        env = build_event(
            event_type="order.confirmed",
            aggregate_type="order",
            aggregate_id="ord_poison_demo",
            product_id="prod-diwali-lights",
            store_id="store-001",
            version=999,
            payload={"order_id": "ord_poison_demo", "user_id": "demo-user", "force_poison": True},
        )
        broker.publish(env)
        # Run 3 poll cycles so the poison pill immediately retries & enters DLQ for demo clarity
        for _ in range(settings.consumer_max_retries):
            await asyncio.to_thread(notif_worker.poll_once, "notif-worker-1", 50)
        return {"injected_event_id": env["event_id"], "dlq_depth": broker.update_metrics()["dlq_depth"]}

    @app.post("/api/ops/replay-catalog")
    async def ops_replay_catalog(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return await asyncio.to_thread(catalog_projector.rebuild_from_events)

    @app.post("/api/ops/spike-config")
    async def ops_update_spike_config(
        payload: SpikeConfigRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        if payload.waiting_room_enabled is not None:
            waiting_room.enabled = payload.waiting_room_enabled
        if payload.waiting_room_max_concurrent is not None:
            waiting_room.max_concurrent = max(1, payload.waiting_room_max_concurrent)
        if payload.rate_limit_reserve_per_sec is not None:
            reserve_limiter.rate = max(1.0, payload.rate_limit_reserve_per_sec)
        if payload.rate_limit_reserve_burst is not None:
            reserve_limiter.burst = max(1, payload.rate_limit_reserve_burst)
        return {"waiting_room": waiting_room.stats(), "rate_limit": {"rate": reserve_limiter.rate, "burst": reserve_limiter.burst}}

    @app.post("/api/aiops/ask")
    async def aiops_ask(
        payload: AskRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        return analyze_incident(db, payload.question)

    @app.post("/api/aiops/simulate-incident")
    async def aiops_simulate(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return seed_incident_2003(db)

    @app.get("/api/internal/audit")
    async def audit_endpoint(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return inv_repo.audit_invariants()

    return app


app = create_gateway_app()