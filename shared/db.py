from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Generator, Optional

from shared.config import Settings, get_settings
from shared.seed_data import FESTIVAL_PRODUCTS, generate_stores

try:
    import psycopg
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore
    dict_row = None  # type: ignore
    ConnectionPool = None  # type: ignore


SCHEMA_SQLITE = """
CREATE TABLE IF NOT EXISTS stores (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    city TEXT NOT NULL,
    lat REAL NOT NULL,
    lon REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    category TEXT NOT NULL,
    price_cents INTEGER NOT NULL,
    flash_sale INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS inventory (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    total_stock INTEGER NOT NULL CHECK (total_stock >= 0),
    available_stock INTEGER NOT NULL CHECK (available_stock >= 0),
    reserved_stock INTEGER NOT NULL CHECK (reserved_stock >= 0),
    confirmed_stock INTEGER NOT NULL DEFAULT 0 CHECK (confirmed_stock >= 0),
    version INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL,
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS reservations (
    id TEXT PRIMARY KEY,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    qty INTEGER NOT NULL CHECK (qty > 0),
    status TEXT NOT NULL, -- RESERVED | CONFIRMED | RELEASED | EXPIRED
    expires_at REAL NOT NULL,
    order_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reservations_expiry ON reservations (status, expires_at);
CREATE INDEX IF NOT EXISTS idx_reservations_store_product ON reservations (store_id, product_id, status);

CREATE TABLE IF NOT EXISTS outbox_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    partition_key TEXT NOT NULL,
    product_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    correlation_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING', -- PENDING | PUBLISHED
    created_at REAL NOT NULL,
    published_at REAL
);
CREATE INDEX IF NOT EXISTS idx_outbox_status_seq ON outbox_events (status, seq);

CREATE TABLE IF NOT EXISTS stream_events (
    stream_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    partition_id INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    product_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    envelope_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_stream_partition_seq ON stream_events (partition_id, stream_seq);

CREATE TABLE IF NOT EXISTS consumer_offsets (
    consumer_group TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY (consumer_group, partition_id)
);

CREATE TABLE IF NOT EXISTS consumer_retries (
    consumer_group TEXT NOT NULL,
    event_id TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_at REAL NOT NULL,
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE IF NOT EXISTS dlq_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    consumer_group TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    product_id TEXT NOT NULL,
    envelope_json TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'DEAD', -- DEAD | REPLAYED
    created_at REAL NOT NULL,
    replayed_at REAL
);
CREATE INDEX IF NOT EXISTS idx_dlq_status ON dlq_events (status, id);

CREATE TABLE IF NOT EXISTS processed_events (
    consumer_group TEXT NOT NULL,
    event_id TEXT NOT NULL,
    processed_at REAL NOT NULL,
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE IF NOT EXISTS catalog_read_model (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    name TEXT NOT NULL,
    category TEXT NOT NULL,
    price_cents INTEGER NOT NULL,
    flash_sale INTEGER NOT NULL DEFAULT 0,
    available_stock INTEGER NOT NULL,
    reserved_stock INTEGER NOT NULL,
    confirmed_stock INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 0,
    sold_last_minute INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS sales_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    qty INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    sold_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sales_time ON sales_events (store_id, product_id, sold_at);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    reservation_id TEXT NOT NULL UNIQUE,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    qty INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    status TEXT NOT NULL, -- PENDING_PAYMENT | CONFIRMED | FAILED | CANCELLED
    payment_id TEXT,
    failure_reason TEXT,
    idempotency_key TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_user ON orders (user_id);

CREATE TABLE IF NOT EXISTS order_timeline (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    step TEXT NOT NULL,
    detail TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_order_timeline ON order_timeline (order_id, id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (scope, idem_key)
);

CREATE TABLE IF NOT EXISTS webhook_receipts (
    event_key TEXT PRIMARY KEY,
    order_id TEXT,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    received_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    order_id TEXT,
    event_type TEXT NOT NULL,
    recipient TEXT NOT NULL,
    channel TEXT NOT NULL,
    message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'SENT',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS structured_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    level TEXT NOT NULL,
    service TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    message TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    epoch REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_logs_epoch ON structured_logs (epoch);
"""

SCHEMA_POSTGRES = (
    SCHEMA_SQLITE.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY")
    .replace("REAL", "DOUBLE PRECISION")
)


class Database:
    """Dual-backend database manager (PostgreSQL for prod, SQLite WAL for local zero-dep runs)."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self.settings = settings or get_settings()
        self.backend = self.settings.db_backend
        self._lock = threading.RLock()
        self._pg_pool: Any = None
        self._sqlite_path = self.settings.sqlite_path
        self._sqlite_write_conn: Optional[sqlite3.Connection] = None
        self._sqlite_local = threading.local()

        if self.backend == "postgres":
            if ConnectionPool is None:
                raise RuntimeError("psycopg_pool is required for DB_BACKEND=postgres")
            self._pg_pool = ConnectionPool(
                self.settings.database_url,
                min_size=2,
                max_size=24,
                kwargs={"row_factory": dict_row, "autocommit": False},
            )
        else:
            parent = os.path.dirname(os.path.abspath(self._sqlite_path))
            os.makedirs(parent, exist_ok=True)
            # Initialize persistent WAL write connection
            self._sqlite_write_conn = self._open_sqlite()
            self._sqlite_write_conn.execute("PRAGMA journal_mode=WAL;")
            self._sqlite_write_conn.execute("PRAGMA synchronous=NORMAL;")
            self._sqlite_write_conn.execute("PRAGMA busy_timeout=10000;")
            self._sqlite_write_conn.execute("PRAGMA cache_size=-16000;")
            self._sqlite_write_conn.commit()

    def _open_sqlite(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._sqlite_path, timeout=30.0, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000;")
        conn.execute("PRAGMA foreign_keys=OFF;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _get_sqlite_read_conn(self) -> sqlite3.Connection:
        conn = getattr(self._sqlite_local, "conn", None)
        if conn is None:
            conn = self._open_sqlite()
            self._sqlite_local.conn = conn
        return conn

    def _adapt_sql(self, sql: str) -> str:
        if self.backend == "postgres":
            return sql.replace("?", "%s")
        return sql

    @contextmanager
    def transaction(self, immediate: bool = True) -> Generator[Any, None, None]:
        """Yields a DB cursor inside an atomic transaction.

        - On PostgreSQL: standard ACID transaction (caller uses FOR UPDATE on hot rows).
        - On SQLite: serialized BEGIN IMMEDIATE transaction so concurrent writers never race or oversell.
        """
        if self.backend == "postgres":
            with self._pg_pool.connection() as conn:
                with conn.cursor() as cur:
                    try:
                        yield cur
                        conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
        else:
            with self._lock:
                conn = self._sqlite_write_conn or self._open_sqlite()
                self._sqlite_write_conn = conn
                cur = conn.cursor()
                try:
                    cur.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
                    yield cur
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
                finally:
                    cur.close()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        with self.transaction(immediate=True) as cur:
            cur.execute(self._adapt_sql(sql), params)
            return int(cur.rowcount or 0)

    def fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> Optional[dict[str, Any]]:
        if self.backend == "postgres":
            with self._pg_pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(self._adapt_sql(sql), params)
                    row = cur.fetchone()
                    return dict(row) if row is not None else None
        else:
            with self._lock:
                conn = self._sqlite_write_conn or self._get_sqlite_read_conn()
                cur = conn.execute(sql, params)
                row = cur.fetchone()
                return dict(row) if row is not None else None

    def fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        if self.backend == "postgres":
            with self._pg_pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(self._adapt_sql(sql), params)
                    return [dict(r) for r in cur.fetchall()]
        else:
            with self._lock:
                conn = self._sqlite_write_conn or self._get_sqlite_read_conn()
                cur = conn.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]

    def init_schema(self) -> None:
        if self.backend == "postgres":
            with self._pg_pool.connection() as conn:
                with conn.cursor() as cur:
                    for stmt in SCHEMA_POSTGRES.split(";"):
                        s = stmt.strip()
                        if s:
                            cur.execute(s)
                conn.commit()
        else:
            with self._lock:
                conn = self._sqlite_write_conn or self._open_sqlite()
                self._sqlite_write_conn = conn
                conn.executescript(SCHEMA_SQLITE)
                conn.commit()

    def seed_reference_data(self, store_count: int = 12) -> None:
        stores = generate_stores(store_count)
        now = time.time()
        with self.transaction(immediate=True) as cur:
            for s in stores:
                if self.backend == "postgres":
                    cur.execute(
                        """
                        INSERT INTO stores (id, name, city, lat, lon)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        (s["id"], s["name"], s["city"], s["lat"], s["lon"]),
                    )
                else:
                    cur.execute(
                        "INSERT OR IGNORE INTO stores (id, name, city, lat, lon) VALUES (?, ?, ?, ?, ?)",
                        (s["id"], s["name"], s["city"], s["lat"], s["lon"]),
                    )
            for p in FESTIVAL_PRODUCTS:
                flash = 1 if p["flash_sale"] else 0
                if self.backend == "postgres":
                    cur.execute(
                        """
                        INSERT INTO products (id, name, category, price_cents, flash_sale)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        (p["id"], p["name"], p["category"], p["price_cents"], flash),
                    )
                else:
                    cur.execute(
                        "INSERT OR IGNORE INTO products (id, name, category, price_cents, flash_sale) VALUES (?, ?, ?, ?, ?)",
                        (p["id"], p["name"], p["category"], p["price_cents"], flash),
                    )
            # Seed starter inventory across the first 4 stores so dashboard & nearest-store work immediately
            for idx, s in enumerate(stores[:4]):
                for p in FESTIVAL_PRODUCTS[:8]:
                    qty = 0 if (idx == 0 and p["id"] == "prod-sweets-box") else 100 + idx * 25
                    if self.backend == "postgres":
                        cur.execute(
                            """
                            INSERT INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, confirmed_stock, version, updated_at)
                            VALUES (%s, %s, %s, %s, 0, 0, 1, %s)
                            ON CONFLICT (store_id, product_id) DO NOTHING
                            """,
                            (s["id"], p["id"], qty, qty, now),
                        )
                        cur.execute(
                            """
                            INSERT INTO catalog_read_model (store_id, product_id, name, category, price_cents, flash_sale, available_stock, reserved_stock, confirmed_stock, version, sold_last_minute, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 0, 1, 0, %s)
                            ON CONFLICT (store_id, product_id) DO NOTHING
                            """,
                            (s["id"], p["id"], p["name"], p["category"], p["price_cents"], 1 if p["flash_sale"] else 0, qty, now),
                        )
                    else:
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, confirmed_stock, version, updated_at)
                            VALUES (?, ?, ?, ?, 0, 0, 1, ?)
                            """,
                            (s["id"], p["id"], qty, qty, now),
                        )
                        cur.execute(
                            """
                            INSERT OR IGNORE INTO catalog_read_model (store_id, product_id, name, category, price_cents, flash_sale, available_stock, reserved_stock, confirmed_stock, version, sold_last_minute, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 1, 0, ?)
                            """,
                            (s["id"], p["id"], p["name"], p["category"], p["price_cents"], 1 if p["flash_sale"] else 0, qty, now),
                        )

    def write_log(self, entry: dict[str, Any]) -> None:
        try:
            self.execute(
                """
                INSERT INTO structured_logs (ts, level, service, correlation_id, message, payload_json, epoch)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entry.get("ts", ""),
                    entry.get("level", "INFO"),
                    entry.get("service", "unknown"),
                    entry.get("correlation_id", "-"),
                    entry.get("message", ""),
                    json.dumps(entry, default=str),
                    time.time(),
                ),
            )
        except Exception:
            pass

    def close(self) -> None:
        if self._pg_pool is not None:
            self._pg_pool.close()
        if self._sqlite_write_conn is not None:
            try:
                self._sqlite_write_conn.close()
            except Exception:
                pass
            self._sqlite_write_conn = None


_db_singleton: Optional[Database] = None
_db_singleton_lock = threading.Lock()


def get_db() -> Database:
    global _db_singleton
    with _db_singleton_lock:
        if _db_singleton is None:
            _db_singleton = Database(get_settings())
            _db_singleton.init_schema()
        return _db_singleton


def reset_db_singleton(new_db: Optional[Database] = None) -> None:
    global _db_singleton
    with _db_singleton_lock:
        if _db_singleton is not None and _db_singleton is not new_db:
            _db_singleton.close()
        if new_db is not None:
            new_db.init_schema()
        _db_singleton = new_db
