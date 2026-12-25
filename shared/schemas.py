from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

EVENT_SCHEMA_VERSION = "1.0"

EVENT_TYPES = (
    "inventory.stock_seeded",
    "inventory.reserved",
    "inventory.confirmed",
    "inventory.released",
    "order.created",
    "order.confirmed",
    "order.failed",
    "payment.succeeded",
    "payment.failed",
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def partition_for_product(product_id: str, partitions: int = 8) -> int:
    digest = hashlib.sha256(product_id.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") % max(1, partitions)


def build_event(
    event_type: str,
    aggregate_type: str,
    aggregate_id: str,
    product_id: str,
    store_id: str,
    version: int,
    payload: dict[str, Any],
    correlation_id: Optional[str] = None,
    event_id: Optional[str] = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id or f"evt_{uuid.uuid4().hex}",
        "event_type": event_type,
        "schema_version": EVENT_SCHEMA_VERSION,
        "occurred_at": utc_now_iso(),
        "aggregate_type": aggregate_type,
        "aggregate_id": aggregate_id,
        "partition_key": f"{store_id}:{product_id}",
        "store_id": store_id,
        "product_id": product_id,
        "version": int(version),
        "correlation_id": correlation_id or "-",
        "payload": payload,
    }
