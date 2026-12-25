from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel, Field

from services.inventory.repository import (
    InvalidReservationStateError,
    InventoryRepository,
    ReservationNotFoundError,
    SoldOutError,
)
from shared.auth import issue_user_token, require_admin, require_user, verify_internal_service_token
from shared.broker import get_broker
from shared.config import get_settings
from shared.db import get_db
from shared.logging_obs import (
    ObservabilityMiddleware,
    get_logger,
    log_event,
    metrics_response,
    set_db_log_sink,
)

logger = get_logger("inventory")


class ReserveRequest(BaseModel):
    store_id: str
    product_id: str
    qty: int = Field(default=1, gt=0, le=100)


class ConfirmRequest(BaseModel):
    reservation_id: str
    order_id: Optional[str] = None


class ReleaseRequest(BaseModel):
    reservation_id: str
    reason: str = "compensation"


class EvalSetupRequest(BaseModel):
    store_id: str
    product_id: str
    stock: int = Field(ge=0)
    users: Any = 1


async def _background_workers(repo: InventoryRepository, stop_event: asyncio.Event) -> None:
    settings = get_settings()
    last_sweep = 0.0
    while not stop_event.is_set():
        try:
            await asyncio.to_thread(repo.publish_pending_outbox, 200)
            now = asyncio.get_running_loop().time()
            if now - last_sweep >= settings.ttl_sweep_interval_seconds:
                await asyncio.to_thread(repo.sweep_expired_reservations, 100)
                last_sweep = now
        except Exception as exc:
            log_event(logger, logging.ERROR, "inventory_worker_error", error=str(exc))
        await asyncio.sleep(settings.outbox_poll_interval_seconds)


def create_inventory_app(start_workers: bool = True) -> FastAPI:
    db = get_db()
    db.seed_reference_data()
    set_db_log_sink(db.write_log)
    broker = get_broker(db)
    repo = InventoryRepository(db, broker)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        task: Optional[asyncio.Task[Any]] = None
        if start_workers:
            task = asyncio.create_task(_background_workers(repo, stop_event))
        yield
        stop_event.set()
        if task:
            await task

    app = FastAPI(
        title="Blinkut Inventory Service",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.repo = repo
    app.add_middleware(ObservabilityMiddleware, service_name="inventory")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        audit = repo.audit_invariants()
        return {"status": "ok", "service": "inventory", "db": db.backend, "oversell_count": audit["oversell_count"]}

    @app.get("/metrics")
    async def metrics():
        return metrics_response()

    @app.post("/api/eval/setup")
    async def eval_setup(payload: EvalSetupRequest) -> dict[str, Any]:
        settings = get_settings()
        if not settings.enable_eval_setup:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Eval setup hook disabled")
        seed = await asyncio.to_thread(repo.seed_stock, payload.store_id, payload.product_id, payload.stock)
        # Flush outbox immediately so catalog read model receives seeded stock right away
        await asyncio.to_thread(repo.publish_pending_outbox, 100)

        users_out: list[dict[str, str]] = []
        if isinstance(payload.users, int):
            count = max(0, payload.users)
            for i in range(1, count + 1):
                uid = f"user-{i}"
                users_out.append({"id": uid, "token": issue_user_token(uid)})
        elif isinstance(payload.users, list):
            for entry in payload.users:
                uid = str(entry["id"] if isinstance(entry, dict) else entry)
                users_out.append({"id": uid, "token": issue_user_token(uid)})
        return {"users": users_out, "seeded": seed}

    @app.post("/api/cart/reserve")
    async def reserve_cart(
        payload: ReserveRequest,
        user: dict[str, Any] = Depends(require_user),
    ) -> dict[str, Any]:
        try:
            result = await asyncio.to_thread(
                repo.reserve, payload.store_id, payload.product_id, payload.qty, str(user["sub"])
            )
            return result
        except SoldOutError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

    @app.post("/internal/reservations/confirm")
    async def internal_confirm(
        payload: ConfirmRequest,
        x_service_token: Optional[str] = Header(default=None),
    ) -> dict[str, Any]:
        verify_internal_service_token(x_service_token)
        try:
            return await asyncio.to_thread(repo.confirm, payload.reservation_id, payload.order_id)
        except ReservationNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
        except InvalidReservationStateError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    @app.post("/internal/reservations/release")
    async def internal_release(
        payload: ReleaseRequest,
        x_service_token: Optional[str] = Header(default=None),
    ) -> dict[str, Any]:
        verify_internal_service_token(x_service_token)
        try:
            return await asyncio.to_thread(repo.release, payload.reservation_id, payload.reason, False)
        except ReservationNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @app.get("/internal/reservations/{reservation_id}")
    async def internal_get_reservation(
        reservation_id: str,
        x_service_token: Optional[str] = Header(default=None),
    ) -> dict[str, Any]:
        verify_internal_service_token(x_service_token)
        row = await asyncio.to_thread(repo.get_reservation, reservation_id)
        if not row:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Reservation not found")
        return row

    @app.get("/internal/stock/{store_id}/{product_id}")
    async def internal_get_stock(
        store_id: str,
        product_id: str,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        row = await asyncio.to_thread(repo.get_stock, store_id, product_id)
        if not row:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Stock record not found")
        return row

    @app.get("/internal/audit")
    async def internal_audit(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return await asyncio.to_thread(repo.audit_invariants)

    @app.get("/internal/outbox")
    async def internal_outbox(
        limit: int = 50,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        pending = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
        published = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PUBLISHED'")
        recent = db.fetchall(
            "SELECT seq, event_id, event_type, partition_id, store_id, product_id, version, status, created_at, published_at FROM outbox_events ORDER BY seq DESC LIMIT ?",
            (min(limit, 200),),
        )
        return {
            "pending_count": int(pending["cnt"]) if pending else 0,
            "published_count": int(published["cnt"]) if published else 0,
            "recent": recent,
        }

    return app


app = create_inventory_app()
