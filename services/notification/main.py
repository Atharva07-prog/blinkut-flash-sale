from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import Depends, FastAPI
from pydantic import BaseModel

from shared.auth import require_admin

from shared.broker import EventBroker, get_broker
from shared.config import get_settings
from shared.db import Database, get_db
from shared.logging_obs import ObservabilityMiddleware, get_logger, log_event, metrics_response, set_db_log_sink
from shared.schemas import build_event

logger = get_logger("notification")
CONSUMER_GROUP = "notification-worker"


class NotificationWorker:
    """Idempotent consumer group worker with retry backoff and DLQ routing (G2)."""

    def __init__(self, db: Database, broker: EventBroker) -> None:
        self.db = db
        self.broker = broker
        self.settings = get_settings()

    def handle_event(self, envelope: dict[str, Any]) -> bool:
        event_id = envelope["event_id"]
        event_type = envelope["event_type"]
        payload = envelope.get("payload", {})
        if payload.get("force_poison") is True:
            raise RuntimeError(f"Simulated poison pill event {event_id}")

        if event_type not in {"order.confirmed", "order.failed", "payment.failed", "inventory.released"}:
            return False

        # Only notify on meaningful customer events
        if event_type == "inventory.released" and not payload.get("expired"):
            return False

        now = time.time()
        with self.db.transaction(immediate=True) as cur:
            cur.execute(
                self.db._adapt_sql("SELECT 1 FROM processed_events WHERE consumer_group = ? AND event_id = ?"),
                (CONSUMER_GROUP, event_id),
            )
            if cur.fetchone() is not None:
                return False

            recipient = str(payload.get("user_id") or payload.get("reservation_id") or "customer")
            order_id = payload.get("order_id")
            if event_type == "order.confirmed":
                msg = f"Order {order_id} confirmed! Your festival drop is packed for 10-minute delivery."
            elif event_type in {"order.failed", "payment.failed"}:
                msg = f"Order {order_id} failed ({payload.get('reason', 'payment issue')}). Reserved stock released."
            else:
                msg = f"Reservation {payload.get('reservation_id')} expired and stock was returned to the pool."

            cur.execute(
                self.db._adapt_sql(
                    "INSERT OR IGNORE INTO notifications (event_id, order_id, event_type, recipient, channel, message, status, created_at) VALUES (?, ?, ?, ?, 'push+email', ?, 'SENT', ?)"
                    if self.db.backend == "sqlite"
                    else "INSERT INTO notifications (event_id, order_id, event_type, recipient, channel, message, status, created_at) VALUES (%s, %s, %s, %s, 'push+email', %s, 'SENT', %s) ON CONFLICT DO NOTHING"
                ),
                (event_id, order_id, event_type, recipient, msg, now),
            )
            cur.execute(
                self.db._adapt_sql(
                    "INSERT OR IGNORE INTO processed_events (consumer_group, event_id, processed_at) VALUES (?, ?, ?)"
                    if self.db.backend == "sqlite"
                    else "INSERT INTO processed_events (consumer_group, event_id, processed_at) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING"
                ),
                (CONSUMER_GROUP, event_id, now),
            )
        log_event(logger, logging.INFO, "notification_sent", event_id=event_id, event_type=event_type, order_id=order_id)
        return True

    def poll_once(self, consumer_name: str = "notif-1", batch_size: int = 50) -> int:
        batch = self.broker.read_batch(CONSUMER_GROUP, consumer_name, count=batch_size)
        sent = 0
        for item in batch:
            try:
                if self.handle_event(item["envelope"]):
                    sent += 1
                self.broker.ack(CONSUMER_GROUP, item)
            except Exception as exc:
                moved = self.broker.record_failure_or_dlq(
                    CONSUMER_GROUP, item, str(exc), max_retries=self.settings.consumer_max_retries
                )
                log_event(
                    logger,
                    logging.ERROR,
                    "notification_processing_failed",
                    event_id=item["envelope"].get("event_id"),
                    error=str(exc),
                    moved_to_dlq=moved,
                )
        if batch:
            self.broker.update_metrics([CONSUMER_GROUP])
        return sent


class ReplayRequest(BaseModel):
    dlq_id: Optional[int] = None


def create_notification_app(start_worker: bool = True) -> FastAPI:
    db = get_db()
    set_db_log_sink(db.write_log)
    broker = get_broker(db)
    worker = NotificationWorker(db, broker)

    async def _loop(stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.to_thread(worker.poll_once, "notif-worker-1", 50)
            except Exception as exc:
                log_event(logger, logging.ERROR, "notification_loop_error", error=str(exc))
            await asyncio.sleep(0.1)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        task: Optional[asyncio.Task[Any]] = None
        if start_worker:
            task = asyncio.create_task(_loop(stop_event))
        yield
        stop_event.set()
        if task:
            await task

    app = FastAPI(title="Blinkut Notification Worker", version="1.0.0", lifespan=lifespan)
    app.state.worker = worker
    app.add_middleware(ObservabilityMiddleware, service_name="notification")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "service": "notification", "consumer_lag": broker.consumer_lag(CONSUMER_GROUP)}

    @app.get("/metrics")
    async def metrics():
        return metrics_response()

    @app.get("/internal/notifications")
    async def list_notifications(
        limit: int = 50,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        rows = db.fetchall("SELECT * FROM notifications ORDER BY id DESC LIMIT ?", (min(limit, 200),))
        return {"notifications": rows, "count": len(rows)}

    @app.get("/internal/dlq")
    async def list_dlq(
        status: Optional[str] = None,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        items = broker.list_dlq(status=status)
        return {"dlq": items, "count": len(items)}

    @app.post("/internal/dlq/replay")
    async def replay_dlq(
        payload: ReplayRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        return await asyncio.to_thread(broker.replay_dlq, payload.dlq_id)

    @app.post("/internal/dlq/inject-poison")
    async def inject_poison(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        """Injects a poison event for testing G2 DLQ routing & replay."""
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
        return {"injected_event_id": env["event_id"], "note": "Worker will retry 3 times then route to DLQ."}

    return app


app = create_notification_app()
