from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Any, Optional

from shared.broker import EventBroker
from shared.config import get_settings
from shared.db import Database
from shared.logging_obs import (
    INVENTORY_OVERSELL_COUNT,
    INVENTORY_RESERVATIONS_TOTAL,
    correlation_id_var,
    get_logger,
    log_event,
)
from shared.schemas import build_event, partition_for_product

logger = get_logger("inventory")


class SoldOutError(Exception):
    pass


class ReservationNotFoundError(Exception):
    pass


class InvalidReservationStateError(Exception):
    pass


class InventoryRepository:
    """Atomic, zero-oversell inventory source of truth with transactional outbox.

    Every state mutation writes the updated inventory row, reservation row, AND outbox event
    inside a SINGLE database transaction (zero dual writes).

    Zero-oversell guarantee:
    - PostgreSQL: `SELECT ... FOR UPDATE` on `(store_id, product_id)` + atomic `UPDATE ... WHERE available_stock >= %s` + `CHECK (available_stock >= 0)`.
    - SQLite WAL: serialized `BEGIN IMMEDIATE` write transaction + atomic `UPDATE ... WHERE available_stock >= ?` + `CHECK (available_stock >= 0)`.
    """

    def __init__(self, db: Database, broker: EventBroker) -> None:
        self.db = db
        self.broker = broker
        self.settings = get_settings()

    def _insert_outbox(self, cur: Any, envelope: dict[str, Any]) -> None:
        partition_id = partition_for_product(envelope["product_id"], self.broker.partitions)
        now = time.time()
        sql = self.db._adapt_sql(
            """
            INSERT INTO outbox_events (
                event_id, event_type, partition_id, partition_key, product_id, store_id,
                aggregate_type, aggregate_id, version, correlation_id, payload_json, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
            """
        )
        cur.execute(
            sql,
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

    def _row_value(self, row: Any, key: str) -> Any:
        if row is None:
            return None
        return row[key] if isinstance(row, dict) else row[key]

    def seed_stock(self, store_id: str, product_id: str, stock: int) -> dict[str, Any]:
        """Atomically seeds/resets exact stock for eval/setup or admin drop scheduling."""
        if stock < 0:
            raise ValueError("stock must be >= 0")
        now = time.time()
        cid = correlation_id_var.get("-")
        with self.db.transaction(immediate=True) as cur:
            # Ensure store & product reference rows exist even for arbitrary eval IDs
            if self.db.backend == "postgres":
                cur.execute(
                    "INSERT INTO stores (id, name, city, lat, lon) VALUES (%s, %s, 'Festival Drop', 12.9716, 77.5946) ON CONFLICT (id) DO NOTHING",
                    (store_id, f"Blinkut Store {store_id}"),
                )
                cur.execute(
                    "INSERT INTO products (id, name, category, price_cents, flash_sale) VALUES (%s, %s, 'Flash Sale', 99900, 1) ON CONFLICT (id) DO NOTHING",
                    (product_id, f"Flash Product {product_id}"),
                )
                cur.execute(
                    "SELECT version FROM inventory WHERE store_id = %s AND product_id = %s FOR UPDATE",
                    (store_id, product_id),
                )
            else:
                cur.execute(
                    "INSERT OR IGNORE INTO stores (id, name, city, lat, lon) VALUES (?, ?, 'Festival Drop', 12.9716, 77.5946)",
                    (store_id, f"Blinkut Store {store_id}"),
                )
                cur.execute(
                    "INSERT OR IGNORE INTO products (id, name, category, price_cents, flash_sale) VALUES (?, ?, 'Flash Sale', 99900, 1)",
                    (product_id, f"Flash Product {product_id}"),
                )
                cur.execute(
                    "SELECT version FROM inventory WHERE store_id = ? AND product_id = ?",
                    (store_id, product_id),
                )
            existing = cur.fetchone()
            next_version = (int(self._row_value(existing, "version")) + 1) if existing else 1

            # Clear stale active reservations for deterministic eval setup resets
            cur.execute(
                self.db._adapt_sql(
                    "UPDATE reservations SET status = 'RELEASED', updated_at = ? WHERE store_id = ? AND product_id = ? AND status = 'RESERVED'"
                ),
                (now, store_id, product_id),
            )

            if self.db.backend == "postgres":
                cur.execute(
                    """
                    INSERT INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, confirmed_stock, version, updated_at)
                    VALUES (%s, %s, %s, %s, 0, 0, %s, %s)
                    ON CONFLICT (store_id, product_id) DO UPDATE SET
                        total_stock = EXCLUDED.total_stock,
                        available_stock = EXCLUDED.available_stock,
                        reserved_stock = 0,
                        confirmed_stock = 0,
                        version = EXCLUDED.version,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (store_id, product_id, stock, stock, next_version, now),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, confirmed_stock, version, updated_at)
                    VALUES (?, ?, ?, ?, 0, 0, ?, ?)
                    ON CONFLICT (store_id, product_id) DO UPDATE SET
                        total_stock = excluded.total_stock,
                        available_stock = excluded.available_stock,
                        reserved_stock = 0,
                        confirmed_stock = 0,
                        version = excluded.version,
                        updated_at = excluded.updated_at
                    """,
                    (store_id, product_id, stock, stock, next_version, now),
                )

            cur.execute(
                self.db._adapt_sql("SELECT name, category, price_cents, flash_sale FROM products WHERE id = ?"),
                (product_id,),
            )
            prod = cur.fetchone()
            event = build_event(
                event_type="inventory.stock_seeded",
                aggregate_type="inventory",
                aggregate_id=f"{store_id}:{product_id}",
                product_id=product_id,
                store_id=store_id,
                version=next_version,
                correlation_id=cid,
                payload={
                    "store_id": store_id,
                    "product_id": product_id,
                    "name": self._row_value(prod, "name") if prod else product_id,
                    "category": self._row_value(prod, "category") if prod else "Flash Sale",
                    "price_cents": int(self._row_value(prod, "price_cents")) if prod else 99900,
                    "flash_sale": int(self._row_value(prod, "flash_sale")) if prod else 1,
                    "total_stock": stock,
                    "available_stock": stock,
                    "reserved_stock": 0,
                    "confirmed_stock": 0,
                },
            )
            self._insert_outbox(cur, event)

        log_event(
            logger,
            logging.INFO,
            "stock_seeded",
            store_id=store_id,
            product_id=product_id,
            stock=stock,
            version=next_version,
        )
        return {
            "store_id": store_id,
            "product_id": product_id,
            "stock": stock,
            "version": next_version,
            "event_id": event["event_id"],
        }

    def reserve(
        self,
        store_id: str,
        product_id: str,
        qty: int,
        user_id: str,
        ttl_seconds: Optional[int] = None,
    ) -> dict[str, Any]:
        if qty <= 0:
            raise ValueError("qty must be > 0")
        ttl = ttl_seconds if ttl_seconds is not None else self.settings.reservation_ttl_seconds
        now = time.time()
        expires_at = now + ttl
        reservation_id = f"res_{uuid.uuid4().hex}"
        cid = correlation_id_var.get("-")

        with self.db.transaction(immediate=True) as cur:
            if self.db.backend == "postgres":
                cur.execute(
                    "SELECT available_stock, reserved_stock, confirmed_stock, version FROM inventory WHERE store_id = %s AND product_id = %s FOR UPDATE",
                    (store_id, product_id),
                )
            else:
                cur.execute(
                    "SELECT available_stock, reserved_stock, confirmed_stock, version FROM inventory WHERE store_id = ? AND product_id = ?",
                    (store_id, product_id),
                )
            inv = cur.fetchone()
            if inv is None or int(self._row_value(inv, "available_stock")) < qty:
                INVENTORY_RESERVATIONS_TOTAL.labels(outcome="sold_out").inc()
                raise SoldOutError(f"Insufficient stock for {product_id} at {store_id}")

            # Conditional atomic decrement (belt-and-suspenders alongside lock + CHECK constraint)
            cur.execute(
                self.db._adapt_sql(
                    """
                    UPDATE inventory
                    SET available_stock = available_stock - ?,
                        reserved_stock = reserved_stock + ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE store_id = ? AND product_id = ? AND available_stock >= ?
                    """
                ),
                (qty, qty, now, store_id, product_id, qty),
            )
            if int(cur.rowcount or 0) != 1:
                INVENTORY_RESERVATIONS_TOTAL.labels(outcome="sold_out").inc()
                raise SoldOutError(f"Sold out for {product_id} at {store_id}")

            new_available = int(self._row_value(inv, "available_stock")) - qty
            new_reserved = int(self._row_value(inv, "reserved_stock")) + qty
            new_confirmed = int(self._row_value(inv, "confirmed_stock"))
            new_version = int(self._row_value(inv, "version")) + 1

            cur.execute(
                self.db._adapt_sql(
                    """
                    INSERT INTO reservations (id, store_id, product_id, user_id, qty, status, expires_at, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, 'RESERVED', ?, ?, ?)
                    """
                ),
                (reservation_id, store_id, product_id, user_id, qty, expires_at, now, now),
            )

            event = build_event(
                event_type="inventory.reserved",
                aggregate_type="reservation",
                aggregate_id=reservation_id,
                product_id=product_id,
                store_id=store_id,
                version=new_version,
                correlation_id=cid,
                payload={
                    "reservation_id": reservation_id,
                    "user_id": user_id,
                    "qty": qty,
                    "expires_at": expires_at,
                    "available_stock": new_available,
                    "reserved_stock": new_reserved,
                    "confirmed_stock": new_confirmed,
                },
            )
            self._insert_outbox(cur, event)

        INVENTORY_RESERVATIONS_TOTAL.labels(outcome="reserved").inc()
        log_event(
            logger,
            logging.INFO,
            "inventory_reserved",
            reservation_id=reservation_id,
            store_id=store_id,
            product_id=product_id,
            qty=qty,
            user_id=user_id,
            available_after=new_available,
            version=new_version,
        )
        return {
            "reservation_id": reservation_id,
            "store_id": store_id,
            "product_id": product_id,
            "user_id": user_id,
            "qty": qty,
            "status": "RESERVED",
            "expires_at": expires_at,
            "version": new_version,
        }

    def confirm(self, reservation_id: str, order_id: Optional[str] = None) -> dict[str, Any]:
        """Idempotently confirms a RESERVED reservation (moves reserved_stock -> confirmed_stock)."""
        now = time.time()
        cid = correlation_id_var.get("-")
        with self.db.transaction(immediate=True) as cur:
            if self.db.backend == "postgres":
                cur.execute(
                    "SELECT * FROM reservations WHERE id = %s FOR UPDATE",
                    (reservation_id,),
                )
            else:
                cur.execute("SELECT * FROM reservations WHERE id = ?", (reservation_id,))
            res = cur.fetchone()
            if res is None:
                raise ReservationNotFoundError(f"Reservation {reservation_id} not found")

            status = self._row_value(res, "status")
            store_id = self._row_value(res, "store_id")
            product_id = self._row_value(res, "product_id")
            qty = int(self._row_value(res, "qty"))

            if status == "CONFIRMED":
                return {
                    "reservation_id": reservation_id,
                    "status": "CONFIRMED",
                    "store_id": store_id,
                    "product_id": product_id,
                    "qty": qty,
                    "idempotent_replay": True,
                }
            if status != "RESERVED":
                raise InvalidReservationStateError(f"Cannot confirm reservation in state {status}")

            cur.execute(
                self.db._adapt_sql(
                    "SELECT available_stock, reserved_stock, confirmed_stock, version FROM inventory WHERE store_id = ? AND product_id = ?"
                    + (" FOR UPDATE" if self.db.backend == "postgres" else "")
                ),
                (store_id, product_id),
            )
            inv = cur.fetchone()
            if inv is None:
                raise ReservationNotFoundError("Inventory record missing")

            cur.execute(
                self.db._adapt_sql(
                    """
                    UPDATE inventory
                    SET reserved_stock = reserved_stock - ?,
                        confirmed_stock = confirmed_stock + ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE store_id = ? AND product_id = ? AND reserved_stock >= ?
                    """
                ),
                (qty, qty, now, store_id, product_id, qty),
            )
            if int(cur.rowcount or 0) != 1:
                raise InvalidReservationStateError("Reserved stock invariant violation")

            cur.execute(
                self.db._adapt_sql(
                    "UPDATE reservations SET status = 'CONFIRMED', order_id = COALESCE(?, order_id), updated_at = ? WHERE id = ?"
                ),
                (order_id, now, reservation_id),
            )

            new_available = int(self._row_value(inv, "available_stock"))
            new_reserved = int(self._row_value(inv, "reserved_stock")) - qty
            new_confirmed = int(self._row_value(inv, "confirmed_stock")) + qty
            new_version = int(self._row_value(inv, "version")) + 1

            event = build_event(
                event_type="inventory.confirmed",
                aggregate_type="reservation",
                aggregate_id=reservation_id,
                product_id=product_id,
                store_id=store_id,
                version=new_version,
                correlation_id=cid,
                payload={
                    "reservation_id": reservation_id,
                    "order_id": order_id,
                    "qty": qty,
                    "available_stock": new_available,
                    "reserved_stock": new_reserved,
                    "confirmed_stock": new_confirmed,
                },
            )
            self._insert_outbox(cur, event)

        log_event(
            logger,
            logging.INFO,
            "inventory_confirmed",
            reservation_id=reservation_id,
            order_id=order_id,
            store_id=store_id,
            product_id=product_id,
            qty=qty,
            version=new_version,
        )
        return {
            "reservation_id": reservation_id,
            "status": "CONFIRMED",
            "store_id": store_id,
            "product_id": product_id,
            "qty": qty,
            "version": new_version,
            "idempotent_replay": False,
        }

    def release(self, reservation_id: str, reason: str = "compensation", expired: bool = False) -> dict[str, Any]:
        """Idempotently releases a RESERVED reservation back to available_stock."""
        now = time.time()
        cid = correlation_id_var.get("-")
        target_status = "EXPIRED" if expired else "RELEASED"
        with self.db.transaction(immediate=True) as cur:
            cur.execute(
                self.db._adapt_sql(
                    "SELECT * FROM reservations WHERE id = ?"
                    + (" FOR UPDATE" if self.db.backend == "postgres" else "")
                ),
                (reservation_id,),
            )
            res = cur.fetchone()
            if res is None:
                raise ReservationNotFoundError(f"Reservation {reservation_id} not found")

            status = self._row_value(res, "status")
            store_id = self._row_value(res, "store_id")
            product_id = self._row_value(res, "product_id")
            qty = int(self._row_value(res, "qty"))

            if status in {"RELEASED", "EXPIRED"}:
                return {
                    "reservation_id": reservation_id,
                    "status": status,
                    "store_id": store_id,
                    "product_id": product_id,
                    "qty": qty,
                    "idempotent_replay": True,
                }
            if status == "CONFIRMED":
                return {
                    "reservation_id": reservation_id,
                    "status": "CONFIRMED",
                    "store_id": store_id,
                    "product_id": product_id,
                    "qty": qty,
                    "idempotent_replay": True,
                    "note": "Already confirmed; release skipped",
                }

            cur.execute(
                self.db._adapt_sql(
                    "SELECT available_stock, reserved_stock, confirmed_stock, version FROM inventory WHERE store_id = ? AND product_id = ?"
                    + (" FOR UPDATE" if self.db.backend == "postgres" else "")
                ),
                (store_id, product_id),
            )
            inv = cur.fetchone()
            if inv is None:
                raise ReservationNotFoundError("Inventory record missing")

            cur.execute(
                self.db._adapt_sql(
                    """
                    UPDATE inventory
                    SET available_stock = available_stock + ?,
                        reserved_stock = reserved_stock - ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE store_id = ? AND product_id = ? AND reserved_stock >= ?
                    """
                ),
                (qty, qty, now, store_id, product_id, qty),
            )
            cur.execute(
                self.db._adapt_sql("UPDATE reservations SET status = ?, updated_at = ? WHERE id = ?"),
                (target_status, now, reservation_id),
            )

            new_available = int(self._row_value(inv, "available_stock")) + qty
            new_reserved = int(self._row_value(inv, "reserved_stock")) - qty
            new_confirmed = int(self._row_value(inv, "confirmed_stock"))
            new_version = int(self._row_value(inv, "version")) + 1

            event = build_event(
                event_type="inventory.released",
                aggregate_type="reservation",
                aggregate_id=reservation_id,
                product_id=product_id,
                store_id=store_id,
                version=new_version,
                correlation_id=cid,
                payload={
                    "reservation_id": reservation_id,
                    "qty": qty,
                    "reason": reason,
                    "expired": expired,
                    "available_stock": new_available,
                    "reserved_stock": new_reserved,
                    "confirmed_stock": new_confirmed,
                },
            )
            self._insert_outbox(cur, event)

        log_event(
            logger,
            logging.INFO,
            "inventory_released",
            reservation_id=reservation_id,
            store_id=store_id,
            product_id=product_id,
            qty=qty,
            reason=reason,
            expired=expired,
            version=new_version,
        )
        return {
            "reservation_id": reservation_id,
            "status": target_status,
            "store_id": store_id,
            "product_id": product_id,
            "qty": qty,
            "version": new_version,
            "idempotent_replay": False,
        }

    def get_reservation(self, reservation_id: str) -> Optional[dict[str, Any]]:
        return self.db.fetchone("SELECT * FROM reservations WHERE id = ?", (reservation_id,))

    def get_stock(self, store_id: str, product_id: str) -> Optional[dict[str, Any]]:
        return self.db.fetchone(
            "SELECT * FROM inventory WHERE store_id = ? AND product_id = ?",
            (store_id, product_id),
        )

    def sweep_expired_reservations(self, limit: int = 100) -> int:
        """Releases all reservations whose TTL has elapsed."""
        now = time.time()
        rows = self.db.fetchall(
            "SELECT id FROM reservations WHERE status = 'RESERVED' AND expires_at <= ? LIMIT ?",
            (now, limit),
        )
        released = 0
        for row in rows:
            res = self.release(row["id"], reason="ttl_expired", expired=True)
            if not res.get("idempotent_replay"):
                released += 1
        return released

    def publish_pending_outbox(self, limit: int = 200) -> int:
        """Publishes pending outbox rows to the partitioned event broker in sequence order."""
        rows = self.db.fetchall(
            "SELECT seq, event_id, payload_json FROM outbox_events WHERE status = 'PENDING' ORDER BY seq ASC LIMIT ?",
            (limit,),
        )
        published = 0
        now = time.time()
        for row in rows:
            envelope = json.loads(row["payload_json"])
            self.broker.publish(envelope)
            self.db.execute(
                "UPDATE outbox_events SET status = 'PUBLISHED', published_at = ? WHERE seq = ?",
                (now, row["seq"]),
            )
            published += 1
        return published

    def audit_invariants(self) -> dict[str, Any]:
        """Checks zero-oversell invariant across every (store_id, product_id) row."""
        rows = self.db.fetchall("SELECT * FROM inventory")
        violations: list[dict[str, Any]] = []
        for r in rows:
            avail = int(r["available_stock"])
            resv = int(r["reserved_stock"])
            conf = int(r["confirmed_stock"])
            total = int(r["total_stock"])
            if avail < 0 or resv < 0 or conf < 0 or (avail + resv + conf != total):
                violations.append(r)
        INVENTORY_OVERSELL_COUNT.set(len(violations))
        return {
            "checked_rows": len(rows),
            "oversell_count": len(violations),
            "violations": violations,
            "invariant_ok": len(violations) == 0,
        }
