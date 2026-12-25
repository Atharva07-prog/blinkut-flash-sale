from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from typing import Any, Optional

from shared.broker import EventBroker
from shared.config import get_settings
from shared.db import Database
from shared.logging_obs import CACHE_LOOKUPS_TOTAL, get_logger, log_event

logger = get_logger("catalog")


class VersionedCache:
    """L1 in-memory LRU TTL cache with event-driven invalidation (plus optional Redis L2)."""

    def __init__(self, ttl_seconds: int = 15, max_entries: int = 2000, redis_client: Any = None) -> None:
        self.ttl = ttl_seconds
        self.max_entries = max_entries
        self._redis = redis_client
        self._lock = threading.Lock()
        self._l1: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    def get(self, key: str) -> tuple[Optional[Any], str]:
        now = time.time()
        with self._lock:
            item = self._l1.get(key)
            if item is not None:
                expires_at, value = item
                if expires_at > now:
                    self._l1.move_to_end(key)
                    CACHE_LOOKUPS_TOTAL.labels(tier="l1", outcome="hit").inc()
                    return value, "HIT"
                CACHE_LOOKUPS_TOTAL.labels(tier="l1", outcome="stale").inc()
        if self._redis is not None:
            try:
                raw = self._redis.get(f"blinkut:cache:{key}")
                if raw is not None:
                    import json

                    val = json.loads(raw)
                    with self._lock:
                        self._l1[key] = (now + self.ttl, val)
                    CACHE_LOOKUPS_TOTAL.labels(tier="l2", outcome="hit").inc()
                    return val, "HIT-L2"
            except Exception:
                pass
        CACHE_LOOKUPS_TOTAL.labels(tier="l1", outcome="miss").inc()
        return None, "MISS"

    def set(self, key: str, value: Any) -> None:
        now = time.time()
        with self._lock:
            self._l1[key] = (now + self.ttl, value)
            self._l1.move_to_end(key)
            while len(self._l1) > self.max_entries:
                self._l1.popitem(last=False)
        if self._redis is not None:
            try:
                import json

                self._redis.setex(f"blinkut:cache:{key}", self.ttl, json.dumps(value, default=str))
            except Exception:
                pass

    def invalidate(self, key: str) -> None:
        with self._lock:
            self._l1.pop(key, None)
        if self._redis is not None:
            try:
                self._redis.delete(f"blinkut:cache:{key}")
            except Exception:
                pass

    def clear(self) -> None:
        with self._lock:
            self._l1.clear()


class CatalogProjector:
    """Idempotent CQRS consumer projecting inventory/order events into `catalog_read_model`.

    Guarantees:
    - Idempotent via `processed_events` table keyed by `(consumer_group, event_id)`.
    - Monotonic per-(store_id, product_id) version guard: older/reordered versions are ignored.
    - Invalidates L1/L2 cache for the affected `store_id` on every applied update.
    - Supports full event-log replay (`rebuild_from_events`).
    """

    CONSUMER_GROUP = "catalog-read-model"

    def __init__(self, db: Database, broker: EventBroker, cache: VersionedCache) -> None:
        self.db = db
        self.broker = broker
        self.cache = cache
        self.settings = get_settings()

    def apply_event(self, envelope: dict[str, Any], force_ignore_dedup: bool = False) -> bool:
        event_id = envelope["event_id"]
        event_type = envelope["event_type"]
        store_id = envelope["store_id"]
        product_id = envelope["product_id"]
        version = int(envelope.get("version", 0))
        payload = envelope.get("payload", {})
        now = time.time()

        if event_type not in {
            "inventory.stock_seeded",
            "inventory.reserved",
            "inventory.confirmed",
            "inventory.released",
        }:
            return False

        with self.db.transaction(immediate=True) as cur:
            if not force_ignore_dedup:
                cur.execute(
                    self.db._adapt_sql(
                        "SELECT 1 FROM processed_events WHERE consumer_group = ? AND event_id = ?"
                    ),
                    (self.CONSUMER_GROUP, event_id),
                )
                if cur.fetchone() is not None:
                    return False

            cur.execute(
                self.db._adapt_sql(
                    "SELECT version, name, category, price_cents, flash_sale FROM catalog_read_model WHERE store_id = ? AND product_id = ?"
                ),
                (store_id, product_id),
            )
            existing = cur.fetchone()
            current_ver = int(existing["version"]) if existing else 0

            # Enforce monotonic version ordering (ignore stale events)
            if existing is not None and version < current_ver:
                if not force_ignore_dedup:
                    cur.execute(
                        self.db._adapt_sql(
                            "INSERT OR IGNORE INTO processed_events (consumer_group, event_id, processed_at) VALUES (?, ?, ?)"
                            if self.db.backend == "sqlite"
                            else "INSERT INTO processed_events (consumer_group, event_id, processed_at) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING"
                        ),
                        (self.CONSUMER_GROUP, event_id, now),
                    )
                return False

            # Lookup product metadata fallback
            prod_name = payload.get("name") or (existing["name"] if existing else None)
            prod_cat = payload.get("category") or (existing["category"] if existing else None)
            prod_price = payload.get("price_cents") or (existing["price_cents"] if existing else None)
            prod_flash = payload.get("flash_sale") if "flash_sale" in payload else (existing["flash_sale"] if existing else None)
            if prod_name is None:
                cur.execute(
                    self.db._adapt_sql("SELECT name, category, price_cents, flash_sale FROM products WHERE id = ?"),
                    (product_id,),
                )
                prod = cur.fetchone()
                prod_name = prod["name"] if prod else f"Flash Product {product_id}"
                prod_cat = prod["category"] if prod else "Flash Sale"
                prod_price = int(prod["price_cents"]) if prod else 99900
                prod_flash = int(prod["flash_sale"]) if prod else 1

            avail = int(payload.get("available_stock", 0))
            resv = int(payload.get("reserved_stock", 0))
            conf = int(payload.get("confirmed_stock", 0))

            if event_type == "inventory.confirmed":
                qty = int(payload.get("qty", 1))
                cur.execute(
                    self.db._adapt_sql(
                        "INSERT OR IGNORE INTO sales_events (store_id, product_id, qty, event_id, sold_at) VALUES (?, ?, ?, ?, ?)"
                        if self.db.backend == "sqlite"
                        else "INSERT INTO sales_events (store_id, product_id, qty, event_id, sold_at) VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING"
                    ),
                    (store_id, product_id, qty, event_id, now),
                )

            cur.execute(
                self.db._adapt_sql(
                    "SELECT COALESCE(SUM(qty), 0) AS sold FROM sales_events WHERE store_id = ? AND product_id = ? AND sold_at >= ?"
                ),
                (store_id, product_id, now - 60.0),
            )
            sold_row = cur.fetchone()
            sold_last_min = int(sold_row["sold"]) if sold_row else 0

            if self.db.backend == "postgres":
                cur.execute(
                    """
                    INSERT INTO catalog_read_model (
                        store_id, product_id, name, category, price_cents, flash_sale,
                        available_stock, reserved_stock, confirmed_stock, version, sold_last_minute, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (store_id, product_id) DO UPDATE SET
                        name = EXCLUDED.name,
                        category = EXCLUDED.category,
                        price_cents = EXCLUDED.price_cents,
                        flash_sale = EXCLUDED.flash_sale,
                        available_stock = EXCLUDED.available_stock,
                        reserved_stock = EXCLUDED.reserved_stock,
                        confirmed_stock = EXCLUDED.confirmed_stock,
                        version = EXCLUDED.version,
                        sold_last_minute = EXCLUDED.sold_last_minute,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (
                        store_id, product_id, prod_name, prod_cat, int(prod_price), int(prod_flash),
                        avail, resv, conf, version, sold_last_min, now,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO catalog_read_model (
                        store_id, product_id, name, category, price_cents, flash_sale,
                        available_stock, reserved_stock, confirmed_stock, version, sold_last_minute, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (store_id, product_id) DO UPDATE SET
                        name = excluded.name,
                        category = excluded.category,
                        price_cents = excluded.price_cents,
                        flash_sale = excluded.flash_sale,
                        available_stock = excluded.available_stock,
                        reserved_stock = excluded.reserved_stock,
                        confirmed_stock = excluded.confirmed_stock,
                        version = excluded.version,
                        sold_last_minute = excluded.sold_last_minute,
                        updated_at = excluded.updated_at
                    """,
                    (
                        store_id, product_id, prod_name, prod_cat, int(prod_price), int(prod_flash),
                        avail, resv, conf, version, sold_last_min, now,
                    ),
                )

            if not force_ignore_dedup:
                cur.execute(
                    self.db._adapt_sql(
                        "INSERT OR IGNORE INTO processed_events (consumer_group, event_id, processed_at) VALUES (?, ?, ?)"
                        if self.db.backend == "sqlite"
                        else "INSERT INTO processed_events (consumer_group, event_id, processed_at) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING"
                    ),
                    (self.CONSUMER_GROUP, event_id, now),
                )

        # Event-driven cache invalidation
        self.cache.invalidate(f"store:{store_id}:products")
        return True

    def poll_once(self, consumer_name: str = "catalog-worker-1", batch_size: int = 100) -> int:
        batch = self.broker.read_batch(self.CONSUMER_GROUP, consumer_name, count=batch_size)
        applied = 0
        for item in batch:
            try:
                if self.apply_event(item["envelope"]):
                    applied += 1
                self.broker.ack(self.CONSUMER_GROUP, item)
            except Exception as exc:
                moved = self.broker.record_failure_or_dlq(
                    self.CONSUMER_GROUP, item, str(exc), max_retries=self.settings.consumer_max_retries
                )
                log_event(
                    logger,
                    logging.ERROR,
                    "catalog_event_failed",
                    event_id=item["envelope"].get("event_id"),
                    error=str(exc),
                    moved_to_dlq=moved,
                )
        if batch:
            self.broker.update_metrics([self.CONSUMER_GROUP])
        return applied

    def rebuild_from_events(self) -> dict[str, Any]:
        """Replays the entire durable event log from offset 0 to rebuild the CQRS read model."""
        events = self.broker.fetch_all_events_ordered()
        self.db.execute("DELETE FROM catalog_read_model")
        self.db.execute("DELETE FROM sales_events")
        self.db.execute("DELETE FROM processed_events WHERE consumer_group = ?", (self.CONSUMER_GROUP,))
        self.cache.clear()
        applied = 0
        for env in events:
            if self.apply_event(env, force_ignore_dedup=False):
                applied += 1
        self.cache.clear()
        log_event(logger, logging.INFO, "catalog_rebuilt_from_events", total_events=len(events), applied=applied)
        return {"total_events_scanned": len(events), "events_applied": applied}
