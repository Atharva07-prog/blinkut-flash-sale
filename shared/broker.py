from __future__ import annotations

import json
import threading
import time
from typing import Any, Optional

from shared.config import Settings, get_settings
from shared.db import Database
from shared.logging_obs import CONSUMER_LAG_GAUGE, DLQ_DEPTH_GAUGE
from shared.schemas import partition_for_product

try:
    import redis
except ImportError:  # pragma: no cover
    redis = None  # type: ignore


class EventBroker:
    """Partitioned event stream broker with consumer groups, per-product ordering, retries & DLQ.

    Supports:
    - `BROKER_BACKEND=redis`  -> Redis Streams (`blinkut:events:p{i}`, `blinkut:dlq`)
    - `BROKER_BACKEND=sqlite` -> Durable SQLite partitioned stream tables (zero external deps)
    """

    def __init__(self, db: Database, settings: Optional[Settings] = None) -> None:
        self.db = db
        self.settings = settings or get_settings()
        self.backend = self.settings.broker_backend
        self.partitions = max(1, self.settings.stream_partitions)
        self._redis: Any = None
        if self.backend == "redis":
            if redis is None:
                raise RuntimeError("redis package is required for BROKER_BACKEND=redis")
            self._redis = redis.Redis.from_url(self.settings.redis_url, decode_responses=True)

    def _stream_name(self, partition_id: int) -> str:
        return f"blinkut:events:p{partition_id}"

    @property
    def dlq_stream_name(self) -> str:
        return "blinkut:dlq"

    def ensure_consumer_group(self, consumer_group: str) -> None:
        if self.backend == "redis":
            for p in range(self.partitions):
                try:
                    self._redis.xgroup_create(self._stream_name(p), consumer_group, id="0", mkstream=True)
                except Exception as exc:
                    if "BUSYGROUP" not in str(exc):
                        raise
        else:
            now = time.time()
            with self.db.transaction(immediate=True) as cur:
                for p in range(self.partitions):
                    cur.execute(
                        self.db._adapt_sql(
                            "INSERT OR IGNORE INTO consumer_offsets (consumer_group, partition_id, last_seq, updated_at) VALUES (?, ?, 0, ?)"
                            if self.db.backend == "sqlite"
                            else "INSERT INTO consumer_offsets (consumer_group, partition_id, last_seq, updated_at) VALUES (%s, %s, 0, %s) ON CONFLICT DO NOTHING"
                        ),
                        (consumer_group, p, now),
                    )

    def publish(self, envelope: dict[str, Any]) -> int:
        partition_id = partition_for_product(envelope["product_id"], self.partitions)
        envelope_json = json.dumps(envelope, default=str)
        if self.backend == "redis":
            self._redis.xadd(
                self._stream_name(partition_id),
                {
                    "event_id": envelope["event_id"],
                    "event_type": envelope["event_type"],
                    "product_id": envelope["product_id"],
                    "store_id": envelope["store_id"],
                    "version": str(envelope["version"]),
                    "envelope_json": envelope_json,
                },
            )
            return partition_id
        else:
            now = time.time()
            with self.db.transaction(immediate=True) as cur:
                sql = (
                    "INSERT OR IGNORE INTO stream_events (partition_id, event_id, event_type, product_id, store_id, version, envelope_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                    if self.db.backend == "sqlite"
                    else "INSERT INTO stream_events (partition_id, event_id, event_type, product_id, store_id, version, envelope_json, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING"
                )
                cur.execute(
                    sql,
                    (
                        partition_id,
                        envelope["event_id"],
                        envelope["event_type"],
                        envelope["product_id"],
                        envelope["store_id"],
                        int(envelope["version"]),
                        envelope_json,
                        now,
                    ),
                )
            return partition_id

    def read_batch(self, consumer_group: str, consumer_name: str, count: int = 50) -> list[dict[str, Any]]:
        """Reads ordered events per partition for a consumer group."""
        self.ensure_consumer_group(consumer_group)
        items: list[dict[str, Any]] = []
        if self.backend == "redis":
            streams = {self._stream_name(p): ">" for p in range(self.partitions)}
            resp = self._redis.xreadgroup(
                groupname=consumer_group,
                consumername=consumer_name,
                streams=streams,
                count=count,
                block=50,
            )
            for stream_key, messages in resp or []:
                partition_id = int(str(stream_key).split(":p")[-1])
                for msg_id, fields in messages:
                    envelope = json.loads(fields["envelope_json"])
                    items.append(
                        {
                            "ack_token": msg_id,
                            "partition_id": partition_id,
                            "seq": msg_id,
                            "envelope": envelope,
                        }
                    )
            return items
        else:
            for p in range(self.partitions):
                offset_row = self.db.fetchone(
                    "SELECT last_seq FROM consumer_offsets WHERE consumer_group = ? AND partition_id = ?",
                    (consumer_group, p),
                )
                last_seq = int(offset_row["last_seq"]) if offset_row else 0
                rows = self.db.fetchall(
                    """
                    SELECT stream_seq, partition_id, event_id, envelope_json
                    FROM stream_events
                    WHERE partition_id = ? AND stream_seq > ?
                    ORDER BY stream_seq ASC
                    LIMIT ?
                    """,
                    (p, last_seq, count),
                )
                for row in rows:
                    items.append(
                        {
                            "ack_token": int(row["stream_seq"]),
                            "partition_id": int(row["partition_id"]),
                            "seq": int(row["stream_seq"]),
                            "envelope": json.loads(row["envelope_json"]),
                        }
                    )
            return items

    def ack(self, consumer_group: str, item: dict[str, Any]) -> None:
        if self.backend == "redis":
            self._redis.xack(self._stream_name(item["partition_id"]), consumer_group, item["ack_token"])
        else:
            now = time.time()
            seq = int(item["ack_token"])
            pid = int(item["partition_id"])
            with self.db.transaction(immediate=True) as cur:
                cur.execute(
                    self.db._adapt_sql(
                        """
                        UPDATE consumer_offsets
                        SET last_seq = CASE WHEN ? > last_seq THEN ? ELSE last_seq END,
                            updated_at = ?
                        WHERE consumer_group = ? AND partition_id = ?
                        """
                    ),
                    (seq, seq, now, consumer_group, pid),
                )

    def record_failure_or_dlq(
        self,
        consumer_group: str,
        item: dict[str, Any],
        error_reason: str,
        max_retries: int = 3,
    ) -> bool:
        """Increments retry counter. If attempts >= max_retries, routes event to DLQ and acks it.

        Returns True if moved to DLQ, False if caller should retry later.
        """
        envelope = item["envelope"]
        event_id = envelope["event_id"]
        now = time.time()
        with self.db.transaction(immediate=True) as cur:
            row_sql = self.db._adapt_sql(
                "SELECT attempts FROM consumer_retries WHERE consumer_group = ? AND event_id = ?"
            )
            cur.execute(row_sql, (consumer_group, event_id))
            existing = cur.fetchone()
            attempts = (int(existing["attempts"]) if existing else 0) + 1
            if existing:
                cur.execute(
                    self.db._adapt_sql(
                        "UPDATE consumer_retries SET attempts = ?, last_error = ?, updated_at = ? WHERE consumer_group = ? AND event_id = ?"
                    ),
                    (attempts, error_reason[:500], now, consumer_group, event_id),
                )
            else:
                cur.execute(
                    self.db._adapt_sql(
                        "INSERT INTO consumer_retries (consumer_group, event_id, attempts, last_error, updated_at) VALUES (?, ?, ?, ?, ?)"
                    ),
                    (consumer_group, event_id, attempts, error_reason[:500], now),
                )

        if attempts >= max_retries:
            self.send_to_dlq(consumer_group, envelope, error_reason, attempts)
            self.ack(consumer_group, item)
            return True
        return False

    def send_to_dlq(self, consumer_group: str, envelope: dict[str, Any], error_reason: str, attempts: int) -> None:
        envelope_json = json.dumps(envelope, default=str)
        now = time.time()
        self.db.execute(
            """
            INSERT INTO dlq_events (consumer_group, event_id, event_type, product_id, envelope_json, error_reason, attempts, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'DEAD', ?)
            """,
            (
                consumer_group,
                envelope["event_id"],
                envelope["event_type"],
                envelope["product_id"],
                envelope_json,
                error_reason[:500],
                attempts,
                now,
            ),
        )
        if self.backend == "redis":
            self._redis.xadd(
                self.dlq_stream_name,
                {
                    "consumer_group": consumer_group,
                    "event_id": envelope["event_id"],
                    "error_reason": error_reason[:500],
                    "envelope_json": envelope_json,
                },
            )
        self.update_metrics([consumer_group])

    def list_dlq(self, status: Optional[str] = None, limit: int = 100) -> list[dict[str, Any]]:
        if status:
            rows = self.db.fetchall(
                "SELECT * FROM dlq_events WHERE status = ? ORDER BY id DESC LIMIT ?",
                (status, limit),
            )
        else:
            rows = self.db.fetchall("SELECT * FROM dlq_events ORDER BY id DESC LIMIT ?", (limit,))
        for r in rows:
            r["envelope"] = json.loads(r["envelope_json"])
        return rows

    def replay_dlq(self, dlq_id: Optional[int] = None) -> dict[str, Any]:
        """Replays one or all DEAD events back into the partitioned event stream with clean retry state."""
        if dlq_id is not None:
            rows = self.db.fetchall("SELECT * FROM dlq_events WHERE id = ? AND status = 'DEAD'", (dlq_id,))
        else:
            rows = self.db.fetchall("SELECT * FROM dlq_events WHERE status = 'DEAD' ORDER BY id ASC")
        replayed_ids: list[int] = []
        now = time.time()
        for row in rows:
            env = json.loads(row["envelope_json"])
            # Give a replay marker and republish using a fresh event_id suffix so consumer reprocesses cleanly
            orig_id = env["event_id"]
            replay_env = dict(env)
            replay_env["event_id"] = f"{orig_id}_replay_{int(now * 1000)}"
            replay_env["replayed_from"] = orig_id
            # Also clear retry counter and processed marker if needed
            self.db.execute(
                "DELETE FROM consumer_retries WHERE consumer_group = ? AND event_id = ?",
                (row["consumer_group"], orig_id),
            )
            self.publish(replay_env)
            self.db.execute(
                "UPDATE dlq_events SET status = 'REPLAYED', replayed_at = ? WHERE id = ?",
                (now, row["id"]),
            )
            replayed_ids.append(int(row["id"]))
        self.update_metrics()
        return {"replayed_count": len(replayed_ids), "replayed_ids": replayed_ids}

    def fetch_all_events_ordered(self) -> list[dict[str, Any]]:
        """Fetches the entire durable event log in order for CQRS read-model rebuild/replay."""
        rows = self.db.fetchall("SELECT envelope_json FROM stream_events ORDER BY stream_seq ASC")
        return [json.loads(r["envelope_json"]) for r in rows]

    def consumer_lag(self, consumer_group: str) -> int:
        if self.backend == "redis":
            total = 0
            for p in range(self.partitions):
                try:
                    info = self._redis.xpending(self._stream_name(p), consumer_group)
                    total += int(info["pending"]) if isinstance(info, dict) else int(info[0])
                except Exception:
                    pass
            return total
        else:
            row = self.db.fetchone(
                """
                SELECT COUNT(*) AS lag
                FROM stream_events se
                LEFT JOIN consumer_offsets co
                  ON co.consumer_group = ? AND co.partition_id = se.partition_id
                WHERE se.stream_seq > COALESCE(co.last_seq, 0)
                """,
                (consumer_group,),
            )
            return int(row["lag"]) if row else 0

    def update_metrics(self, groups: Optional[list[str]] = None) -> dict[str, Any]:
        groups = groups or ["catalog-read-model", "notification-worker"]
        lags = {}
        for g in groups:
            lag = self.consumer_lag(g)
            lags[g] = lag
            CONSUMER_LAG_GAUGE.labels(consumer_group=g).set(lag)
        row = self.db.fetchone("SELECT COUNT(*) AS cnt FROM dlq_events WHERE status = 'DEAD'")
        dlq_depth = int(row["cnt"]) if row else 0
        DLQ_DEPTH_GAUGE.set(dlq_depth)
        return {"consumer_lag": lags, "dlq_depth": dlq_depth}


_broker_singleton: Optional[EventBroker] = None
_broker_lock = threading.Lock()


def get_broker(db: Database) -> EventBroker:
    global _broker_singleton
    with _broker_lock:
        if _broker_singleton is None or _broker_singleton.db is not db:
            _broker_singleton = EventBroker(db, get_settings())
        return _broker_singleton
