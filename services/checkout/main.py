from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Any, Optional

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from pydantic import BaseModel

from services.checkout.mock_payment import MockPaymentProvider
from services.checkout.saga import CheckoutSaga, SagaError
from shared.auth import (
    internal_headers,
    require_admin,
    require_user,
    require_user_or_admin,
    verify_webhook_signature,
)
from shared.broker import get_broker
from shared.config import get_settings
from shared.db import get_db
from shared.logging_obs import (
    ObservabilityMiddleware,
    correlation_id_var,
    get_logger,
    log_event,
    metrics_response,
    set_db_log_sink,
)

logger = get_logger("checkout")


class CheckoutRequest(BaseModel):
    reservation_id: str
    simulate_failure: Optional[bool] = None
    auto_webhook: Optional[bool] = None
    webhook_delay_ms: Optional[int] = None


def create_checkout_app(
    inventory_repo: Any = None,
    start_workers: bool = True,
) -> FastAPI:
    """If `inventory_repo` is passed (unified mode), calls it directly; otherwise calls Inventory HTTP API."""
    settings = get_settings()
    db = get_db()
    db.seed_reference_data()
    set_db_log_sink(db.write_log)
    broker = get_broker(db)
    payment_provider = MockPaymentProvider()

    async def get_reservation(reservation_id: str) -> Optional[dict[str, Any]]:
        if inventory_repo is not None:
            return await asyncio.to_thread(inventory_repo.get_reservation, reservation_id)
        async with httpx.AsyncClient(timeout=settings.inventory_timeout_seconds) as client:
            r = await client.get(
                f"{settings.inventory_service_url}/internal/reservations/{reservation_id}",
                headers=internal_headers(correlation_id_var.get("-")),
            )
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()

    async def confirm_reservation(reservation_id: str, order_id: str) -> dict[str, Any]:
        if inventory_repo is not None:
            return await asyncio.to_thread(inventory_repo.confirm, reservation_id, order_id)
        async with httpx.AsyncClient(timeout=settings.inventory_timeout_seconds) as client:
            r = await client.post(
                f"{settings.inventory_service_url}/internal/reservations/confirm",
                json={"reservation_id": reservation_id, "order_id": order_id},
                headers=internal_headers(correlation_id_var.get("-")),
            )
            r.raise_for_status()
            return r.json()

    async def release_reservation(reservation_id: str, reason: str) -> dict[str, Any]:
        if inventory_repo is not None:
            return await asyncio.to_thread(inventory_repo.release, reservation_id, reason, False)
        async with httpx.AsyncClient(timeout=settings.inventory_timeout_seconds) as client:
            r = await client.post(
                f"{settings.inventory_service_url}/internal/reservations/release",
                json={"reservation_id": reservation_id, "reason": reason},
                headers=internal_headers(correlation_id_var.get("-")),
            )
            r.raise_for_status()
            return r.json()

    saga = CheckoutSaga(db, broker, get_reservation, confirm_reservation, release_reservation)

    async def _outbox_loop(stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.to_thread(saga.publish_pending_outbox, 200)
            except Exception as exc:
                log_event(logger, logging.ERROR, "checkout_outbox_error", error=str(exc))
            await asyncio.sleep(settings.outbox_poll_interval_seconds)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        task: Optional[asyncio.Task[Any]] = None
        if start_workers:
            task = asyncio.create_task(_outbox_loop(stop_event))
        yield
        stop_event.set()
        if task:
            await task

    app = FastAPI(title="Blinkut Checkout Saga Service", version="1.0.0", lifespan=lifespan)
    app.state.saga = saga
    app.state.payment_provider = payment_provider
    app.add_middleware(ObservabilityMiddleware, service_name="checkout")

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
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON body") from exc
        try:
            result = await saga.process_payment_webhook(payload)
            await asyncio.to_thread(saga.publish_pending_outbox, 100)
            return result
        except SagaError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "service": "checkout", "db": db.backend}

    @app.get("/metrics")
    async def metrics():
        return metrics_response()

    @app.post("/api/checkout")
    async def checkout(
        payload: CheckoutRequest,
        user: dict[str, Any] = Depends(require_user),
        idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    ) -> dict[str, Any]:
        if not idempotency_key:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Idempotency-Key header is required",
            )
        intent = payment_provider.create_payment_intent(
            order_id="pending",
            amount_cents=0,
            user_id=str(user["sub"]),
            simulate_failure=payload.simulate_failure,
        )
        try:
            resp, code, replayed = await saga.initiate_checkout(
                user_id=str(user["sub"]),
                reservation_id=payload.reservation_id,
                idempotency_key=idempotency_key,
                payment_id=intent["payment_id"],
            )
        except SagaError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

        await asyncio.to_thread(saga.publish_pending_outbox, 100)

        # Trigger mock delayed webhook only when requested (interactive demo) or globally enabled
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

    @app.post("/api/payments/webhook")
    async def payment_webhook(
        request: Request,
        x_signature: Optional[str] = Header(default=None, alias="X-Signature"),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        return await _handle_raw_webhook(raw_body, x_signature)

    @app.post("/api/demo/trigger-webhook/{order_id}")
    async def demo_trigger_webhook(
        order_id: str,
        succeed: bool = True,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        """Admin-only helper for the interactive console to send an authentic HMAC-signed webhook."""
        order = saga.get_order(order_id)
        if not order:
            raise HTTPException(status_code=404, detail="Order not found")
        raw, sig = payment_provider.build_signed_webhook(
            order_id=order_id,
            payment_id=order.get("payment_id") or f"pay_{order_id}",
            succeeded=succeed,
        )
        return await _handle_raw_webhook(raw, sig)

    @app.get("/api/orders/{order_id}")
    async def get_order(
        order_id: str,
        caller: dict[str, Any] = Depends(require_user_or_admin),
    ) -> dict[str, Any]:
        order = await asyncio.to_thread(saga.get_order, order_id)
        if not order:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
        if not caller.get("is_admin") and str(order["user_id"]) != str(caller["sub"]):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Not authorized to view this order")
        return order

    @app.get("/internal/orders")
    async def list_orders(
        limit: int = 50,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        rows = db.fetchall("SELECT * FROM orders ORDER BY created_at DESC LIMIT ?", (min(limit, 200),))
        return {"orders": rows, "count": len(rows)}

    return app


app = create_checkout_app()
