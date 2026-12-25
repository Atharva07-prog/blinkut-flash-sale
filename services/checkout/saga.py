from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from typing import Any, Awaitable, Callable, Optional

from shared.broker import EventBroker
from shared.config import get_settings
from shared.db import Database
from shared.logging_obs import SAGA_TRANSITIONS_TOTAL, correlation_id_var, get_logger, log_event
from shared.schemas import build_event, partition_for_product

logger = get_logger("checkout")


class SagaError(Exception):
    def __init__(self, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


class CheckoutSaga:
    """Orchestrates the checkout saga:

    1. Validate reservation (belongs to user, still RESERVED and unexpired).
    2. Enforce idempotency via `Idempotency-Key` stored in `idempotency_keys` (exact replay returns cached response).
    3. Create order in `PENDING_PAYMENT` + record payment intent + emit `order.created` outbox event.
    4. On signed `payment.succeeded` webhook -> idempotently call inventory confirm -> order `CONFIRMED` + emit `order.confirmed`.
    5. On signed `payment.failed` webhook or payment timeout -> call inventory release (compensation!) -> order `FAILED` + emit `order.failed`.
    """

    def __init__(
        self,
        db: Database,
        broker: EventBroker,
        get_reservation_fn: Callable[[str], Awaitable[Optional[dict[str, Any]]]],
        confirm_reservation_fn: Callable[[str, str], Awaitable[dict[str, Any]]],
        release_reservation_fn: Callable[[str, str], Awaitable[dict[str, Any]]],
    ) -> None:
        self.db = db
        self.broker = broker
        self.get_reservation = get_reservation_fn
        self.confirm_reservation = confirm_reservation_fn
        self.release_reservation = release_reservation_fn
        self.settings = get_settings()

    def _request_hash(self, user_id: str, reservation_id: str) -> str:
        return hashlib.sha256(f"{user_id}:{reservation_id}".encode("utf-8")).hexdigest()

    def _insert_outbox(self, cur: Any, envelope: dict[str, Any]) -> None:
        partition_id = partition_for_product(envelope["product_id"], self.broker.partitions)
        now = time.time()
        cur.execute(
            self.db._adapt_sql(
                """
                INSERT INTO outbox_events (
                    event_id, event_type, partition_id, partition_key, product_id, store_id,
                    aggregate_type, aggregate_id, version, correlation_id, payload_json, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """
            ),
            (
                envelope["event_id"],
                envelope["event_type"],
                partition_id,
                envelope["partition_key"],
                envelope["product_id"],
                envelope["store_id"],
                envelope["aggregate_type"],
                envelope["aggregate_id"],
                int(envelope["version"]),
                envelope["correlation_id"],
                json.dumps(envelope, default=str),
                now,
            ),
        )

    def _add_timeline(self, cur: Any, order_id: str, step: str, detail: str) -> None:
        cur.execute(
            self.db._adapt_sql(
                "INSERT INTO order_timeline (order_id, step, detail, correlation_id, created_at) VALUES (?, ?, ?, ?, ?)"
            ),
            (order_id, step, detail, correlation_id_var.get("-"), time.time()),
        )

    async def initiate_checkout(
        self,
        user_id: str,
        reservation_id: str,
        idempotency_key: str,
        payment_id: str,
    ) -> tuple[dict[str, Any], int, bool]:
        if not idempotency_key or not idempotency_key.strip():
            raise SagaError("Missing required Idempotency-Key header", status_code=400)

        scope = f"checkout:{user_id}"
        req_hash = self._request_hash(user_id, reservation_id)

        # 1. Idempotency replay check BEFORE touching reservation or payment
        existing_idem = self.db.fetchone(
            "SELECT request_hash, response_status, response_json FROM idempotency_keys WHERE scope = ? AND idem_key = ?",
            (scope, idempotency_key),
        )
        if existing_idem is not None:
            if existing_idem["request_hash"] != req_hash:
                raise SagaError(
                    "Idempotency-Key already used with a different reservation payload",
                    status_code=409,
                )
            cached = json.loads(existing_idem["response_json"])
            cached["idempotent_replay"] = True
            return cached, int(existing_idem["response_status"]), True

        # 2. If another order already exists for this reservation_id, return it safely
        existing_order = self.db.fetchone("SELECT * FROM orders WHERE reservation_id = ?", (reservation_id,))
        if existing_order is not None:
            if existing_order["user_id"] != user_id:
                raise SagaError("Reservation belongs to another user", status_code=403)
            resp = self._format_order(existing_order)
            return resp, 200, True

        # 3. Validate reservation with Inventory service
        reservation = await self.get_reservation(reservation_id)
        if reservation is None:
            raise SagaError(f"Reservation {reservation_id} not found", status_code=404)
        if reservation["user_id"] != user_id:
            raise SagaError("Reservation does not belong to authenticated user", status_code=403)
        if reservation["status"] != "RESERVED":
            raise SagaError(f"Reservation is in state {reservation['status']}", status_code=409)
        if float(reservation["expires_at"]) <= time.time():
            await self.release_reservation(reservation_id, "ttl_expired_at_checkout")
            raise SagaError("Reservation has expired", status_code=409)

        prod = self.db.fetchone("SELECT price_cents FROM products WHERE id = ?", (reservation["product_id"],))
        unit_price = int(prod["price_cents"]) if prod else 99900
        amount_cents = unit_price * int(reservation["qty"])

        order_id = f"ord_{uuid.uuid4().hex[:20]}"
        now = time.time()
        order_response = {
            "id": order_id,
            "order_id": order_id,
            "user_id": user_id,
            "reservation_id": reservation_id,
            "store_id": reservation["store_id"],
            "product_id": reservation["product_id"],
            "qty": int(reservation["qty"]),
            "amount_cents": amount_cents,
            "payment_id": payment_id,
            "status": "PENDING_PAYMENT",
            "idempotent_replay": False,
        }

        try:
            with self.db.transaction(immediate=True) as cur:
                # Double-check inside write tx for concurrent duplicate Idempotency-Key
                cur.execute(
                    self.db._adapt_sql(
                        "SELECT response_status, response_json FROM idempotency_keys WHERE scope = ? AND idem_key = ?"
                    ),
                    (scope, idempotency_key),
                )
                race_idem = cur.fetchone()
                if race_idem is not None:
                    cached = json.loads(race_idem["response_json"])
                    cached["idempotent_replay"] = True
                    return cached, int(race_idem["response_status"]), True

                cur.execute(
                    self.db._adapt_sql(
                        """
                        INSERT INTO orders (
                            id, user_id, reservation_id, store_id, product_id, qty,
                            amount_cents, status, payment_id, idempotency_key, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_PAYMENT', ?, ?, ?, ?)
                        """
                    ),
                    (
                        order_id,
                        user_id,
                        reservation_id,
                        reservation["store_id"],
                        reservation["product_id"],
                        int(reservation["qty"]),
                        amount_cents,
                        payment_id,
                        idempotency_key,
                        now,
                        now,
                    ),
                )
                self._add_timeline(cur, order_id, "RESERVATION_VERIFIED", f"Reservation {reservation_id} locked")
                self._add_timeline(cur, order_id, "PAYMENT_INITIATED", f"Payment intent {payment_id} created (INR {amount_cents/100:.2f})")

                cur.execute(
                    self.db._adapt_sql(
                        """
                        INSERT INTO idempotency_keys (scope, idem_key, request_hash, response_status, response_json, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """
                    ),
                    (scope, idempotency_key, req_hash, 200, json.dumps(order_response), now),
                )

                event = build_event(
                    event_type="order.created",
                    aggregate_type="order",
                    aggregate_id=order_id,
                    product_id=reservation["product_id"],
                    store_id=reservation["store_id"],
                    version=1,
                    correlation_id=correlation_id_var.get("-"),
                    payload={
                        "order_id": order_id,
                        "user_id": user_id,
                        "reservation_id": reservation_id,
                        "payment_id": payment_id,
                        "qty": int(reservation["qty"]),
                        "amount_cents": amount_cents,
                        "status": "PENDING_PAYMENT",
                    },
                )
                self._insert_outbox(cur, event)
        except Exception:
            # A concurrent checkout for the same reservation won the UNIQUE constraint.
            winner = self.db.fetchone("SELECT * FROM orders WHERE reservation_id = ?", (reservation_id,))
            if winner is None or winner["user_id"] != user_id:
                raise
            return self._format_order(winner), 200, True

        SAGA_TRANSITIONS_TOTAL.labels(state="initiated").inc()
        log_event(
            logger,
            logging.INFO,
            "checkout_initiated",
            order_id=order_id,
            reservation_id=reservation_id,
            payment_id=payment_id,
            idempotency_key=idempotency_key,
        )
        return order_response, 200, False

    async def process_payment_webhook(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Handles delayed, duplicated, or failing payment webhooks idempotently."""
        order_id = payload.get("order_id") or (payload.get("data") or {}).get("order_id")
        payment_id = payload.get("payment_id") or (payload.get("data") or {}).get("payment_id")
        status_raw = str(
            payload.get("status")
            or payload.get("type")
            or (payload.get("data") or {}).get("status")
            or ""
        ).lower()
        event_id = str(payload.get("event_id") or f"wh:{order_id}:{payment_id}:{status_raw}")

        # Resolve order by order_id or payment_id
        order = None
        if order_id:
            order = self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if order is None and payment_id:
            order = self.db.fetchone("SELECT * FROM orders WHERE payment_id = ?", (payment_id,))
        if order is None:
            # Accept unknown order_id gracefully or return 404? Return 404 so caller knows order missing.
            raise SagaError(f"Order not found for webhook (order_id={order_id}, payment_id={payment_id})", status_code=404)

        order_id = order["id"]

        # Webhook deduplication
        existing_wh = self.db.fetchone("SELECT * FROM webhook_receipts WHERE event_key = ?", (event_id,))
        if existing_wh is not None:
            SAGA_TRANSITIONS_TOTAL.labels(state="webhook_duplicate").inc()
            log_event(logger, logging.INFO, "webhook_duplicate_ignored", event_id=event_id, order_id=order_id)
            return {"status": "duplicate_ignored", "order_id": order_id, "order_status": order["status"]}

        succeeded = any(k in status_raw for k in ("succeed", "paid", "captured", "complete", "ok", "success"))
        failed = any(k in status_raw for k in ("fail", "declin", "cancel", "error", "timeout", "expired"))
        if not succeeded and not failed:
            # Treat explicit unknown statuses as failure compensation? No, return 400.
            raise SagaError(f"Unrecognized payment webhook status: {status_raw}", status_code=400)

        now = time.time()
        # Prevent double confirm or reversing terminal state
        if order["status"] == "CONFIRMED":
            self.db.execute(
                "INSERT INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (?, ?, 'IGNORED_TERMINAL', ?, ?)",
                (event_id, order_id, json.dumps(payload), now),
            )
            SAGA_TRANSITIONS_TOTAL.labels(state="webhook_duplicate").inc()
            return {"status": "already_confirmed", "order_id": order_id, "order_status": "CONFIRMED"}

        if order["status"] == "FAILED" and failed:
            self.db.execute(
                "INSERT INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (?, ?, 'IGNORED_TERMINAL', ?, ?)",
                (event_id, order_id, json.dumps(payload), now),
            )
            return {"status": "already_failed", "order_id": order_id, "order_status": "FAILED"}

        if succeeded:
            try:
                await self.confirm_reservation(order["reservation_id"], order_id)
            except Exception as exc:
                # Reservation expired before late payment webhook! Compensate by marking FAILED & refund-required.
                reason = f"late_payment_after_reservation_expiry: {exc}"
                with self.db.transaction(immediate=True) as cur:
                    cur.execute(
                        self.db._adapt_sql("UPDATE orders SET status = 'FAILED', failure_reason = ?, updated_at = ? WHERE id = ?"),
                        (reason, now, order_id),
                    )
                    self._add_timeline(cur, order_id, "COMPENSATION_REFUND_NEEDED", reason)
                    cur.execute(
                        self.db._adapt_sql(
                            "INSERT OR IGNORE INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (?, ?, 'LATE_REFUND', ?, ?)"
                            if self.db.backend == "sqlite"
                            else "INSERT INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (%s, %s, 'LATE_REFUND', %s, %s) ON CONFLICT DO NOTHING"
                        ),
                        (event_id, order_id, json.dumps(payload), now),
                    )
                    self._insert_outbox(
                        cur,
                        build_event(
                            event_type="order.failed",
                            aggregate_type="order",
                            aggregate_id=order_id,
                            product_id=order["product_id"],
                            store_id=order["store_id"],
                            version=2,
                            correlation_id=correlation_id_var.get("-"),
                            payload={"order_id": order_id, "user_id": order["user_id"], "reason": reason, "refund_required": True},
                        ),
                    )
                SAGA_TRANSITIONS_TOTAL.labels(state="compensated").inc()
                return {"status": "compensated_refund_required", "order_id": order_id, "order_status": "FAILED"}

            with self.db.transaction(immediate=True) as cur:
                cur.execute(
                    self.db._adapt_sql(
                        "UPDATE orders SET status = 'CONFIRMED', payment_id = COALESCE(?, payment_id), updated_at = ? WHERE id = ?"
                    ),
                    (payment_id, now, order_id),
                )
                self._add_timeline(cur, order_id, "PAYMENT_SUCCEEDED", f"Verified signed webhook ({event_id})")
                self._add_timeline(cur, order_id, "INVENTORY_CONFIRMED", f"Reservation {order['reservation_id']} confirmed")
                cur.execute(
                    self.db._adapt_sql(
                        "INSERT OR IGNORE INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (?, ?, 'CONFIRMED', ?, ?)"
                        if self.db.backend == "sqlite"
                        else "INSERT INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (%s, %s, 'CONFIRMED', %s, %s) ON CONFLICT DO NOTHING"
                    ),
                    (event_id, order_id, json.dumps(payload), now),
                )
                self._insert_outbox(
                    cur,
                    build_event(
                        event_type="payment.succeeded",
                        aggregate_type="payment",
                        aggregate_id=str(payment_id or order_id),
                        product_id=order["product_id"],
                        store_id=order["store_id"],
                        version=2,
                        correlation_id=correlation_id_var.get("-"),
                        payload={"order_id": order_id, "payment_id": payment_id, "amount_cents": int(order["amount_cents"])},
                    ),
                )
                self._insert_outbox(
                    cur,
                    build_event(
                        event_type="order.confirmed",
                        aggregate_type="order",
                        aggregate_id=order_id,
                        product_id=order["product_id"],
                        store_id=order["store_id"],
                        version=2,
                        correlation_id=correlation_id_var.get("-"),
                        payload={
                            "order_id": order_id,
                            "user_id": order["user_id"],
                            "reservation_id": order["reservation_id"],
                            "qty": int(order["qty"]),
                            "amount_cents": int(order["amount_cents"]),
                        },
                    ),
                )
            SAGA_TRANSITIONS_TOTAL.labels(state="confirmed").inc()
            log_event(logger, logging.INFO, "order_confirmed", order_id=order_id, event_id=event_id)
            return {"status": "processed", "order_id": order_id, "order_status": "CONFIRMED"}

        # Failure path -> Compensation: release inventory reservation
        reason = str(payload.get("failure_reason") or payload.get("reason") or "payment_failed")
        await self.release_reservation(order["reservation_id"], reason)
        with self.db.transaction(immediate=True) as cur:
            cur.execute(
                self.db._adapt_sql("UPDATE orders SET status = 'FAILED', failure_reason = ?, updated_at = ? WHERE id = ?"),
                (reason, now, order_id),
            )
            self._add_timeline(cur, order_id, "PAYMENT_FAILED", f"Payment declined ({reason})")
            self._add_timeline(cur, order_id, "INVENTORY_RELEASED_COMPENSATION", f"Reservation {order['reservation_id']} released back to pool")
            cur.execute(
                self.db._adapt_sql(
                    "INSERT OR IGNORE INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (?, ?, 'FAILED', ?, ?)"
                    if self.db.backend == "sqlite"
                    else "INSERT INTO webhook_receipts (event_key, order_id, status, payload_json, received_at) VALUES (%s, %s, 'FAILED', %s, %s) ON CONFLICT DO NOTHING"
                ),
                (event_id, order_id, json.dumps(payload), now),
            )
            self._insert_outbox(
                cur,
                build_event(
                    event_type="payment.failed",
                    aggregate_type="payment",
                    aggregate_id=str(payment_id or order_id),
                    product_id=order["product_id"],
                    store_id=order["store_id"],
                    version=2,
                    correlation_id=correlation_id_var.get("-"),
                    payload={"order_id": order_id, "payment_id": payment_id, "reason": reason},
                ),
            )
            self._insert_outbox(
                cur,
                build_event(
                    event_type="order.failed",
                    aggregate_type="order",
                    aggregate_id=order_id,
                    product_id=order["product_id"],
                    store_id=order["store_id"],
                    version=2,
                    correlation_id=correlation_id_var.get("-"),
                    payload={"order_id": order_id, "user_id": order["user_id"], "reason": reason},
                ),
            )
        SAGA_TRANSITIONS_TOTAL.labels(state="compensated").inc()
        log_event(logger, logging.WARNING, "order_failed_compensated", order_id=order_id, reason=reason)
        return {"status": "compensated", "order_id": order_id, "order_status": "FAILED"}

    def _format_order(self, row: dict[str, Any]) -> dict[str, Any]:
        timeline = self.db.fetchall(
            "SELECT step, detail, correlation_id, created_at FROM order_timeline WHERE order_id = ? ORDER BY id ASC",
            (row["id"],),
        )
        return {
            "id": row["id"],
            "order_id": row["id"],
            "user_id": row["user_id"],
            "reservation_id": row["reservation_id"],
            "store_id": row["store_id"],
            "product_id": row["product_id"],
            "qty": int(row["qty"]),
            "amount_cents": int(row["amount_cents"]),
            "status": row["status"],
            "payment_id": row.get("payment_id"),
            "failure_reason": row.get("failure_reason"),
            "timeline": timeline,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def get_order(self, order_id: str) -> Optional[dict[str, Any]]:
        row = self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        return self._format_order(row) if row else None

    def publish_pending_outbox(self, limit: int = 200) -> int:
        rows = self.db.fetchall(
            "SELECT seq, payload_json FROM outbox_events WHERE status = 'PENDING' ORDER BY seq ASC LIMIT ?",
            (limit,),
        )
        now = time.time()
        published = 0
        for row in rows:
            self.broker.publish(json.loads(row["payload_json"]))
            self.db.execute("UPDATE outbox_events SET status = 'PUBLISHED', published_at = ? WHERE seq = ?", (now, row["seq"]))
            published += 1
        return published
