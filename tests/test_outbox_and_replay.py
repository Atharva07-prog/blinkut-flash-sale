from __future__ import annotations

import os
import tempfile

from services.catalog.consumer import CatalogProjector, VersionedCache
from services.inventory.repository import InventoryRepository
from services.notification.main import NotificationWorker
from shared.broker import EventBroker
from shared.config import Settings
from shared.db import Database
from shared.schemas import build_event


def test_outbox_idempotent_consumer_ordering_and_replay():
    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(db_backend="sqlite", sqlite_path=os.path.join(tmp, "evt.db"), broker_backend="sqlite")
        db = Database(settings)
        db.init_schema()
        broker = EventBroker(db, settings)
        repo = InventoryRepository(db, broker)
        cache = VersionedCache(ttl_seconds=30)
        projector = CatalogProjector(db, broker, cache)

        repo.seed_stock("store-r", "prod-r", 10)
        repo.reserve("store-r", "prod-r", 3, "u1")
        published = repo.publish_pending_outbox()
        assert published == 2

        applied = projector.poll_once()
        assert applied == 2
        row = db.fetchone("SELECT available_stock, reserved_stock, version FROM catalog_read_model WHERE store_id='store-r' AND product_id='prod-r'")
        assert row["available_stock"] == 7
        assert row["reserved_stock"] == 3
        assert row["version"] == 2

        # Duplicate event & stale version must be ignored
        stale = build_event(
            "inventory.reserved", "reservation", "res-stale", "prod-r", "store-r", 1,
            {"available_stock": 999, "reserved_stock": 0, "confirmed_stock": 0},
        )
        assert projector.apply_event(stale) is False
        row_after = db.fetchone("SELECT available_stock FROM catalog_read_model WHERE store_id='store-r' AND product_id='prod-r'")
        assert row_after["available_stock"] == 7

        # Wipe read model and rebuild purely from durable event log!
        rebuild = projector.rebuild_from_events()
        assert rebuild["events_applied"] == 2
        rebuilt_row = db.fetchone("SELECT available_stock, reserved_stock FROM catalog_read_model WHERE store_id='store-r' AND product_id='prod-r'")
        assert rebuilt_row["available_stock"] == 7
        assert rebuilt_row["reserved_stock"] == 3
        db.close()


def test_poison_event_routes_to_dlq_and_replays():
    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(db_backend="sqlite", sqlite_path=os.path.join(tmp, "dlq.db"), broker_backend="sqlite", consumer_max_retries=3)
        db = Database(settings)
        db.init_schema()
        broker = EventBroker(db, settings)
        worker = NotificationWorker(db, broker)

        poison = build_event(
            "order.confirmed", "order", "ord-p", "prod-1", "store-1", 1,
            {"order_id": "ord-p", "user_id": "u1", "force_poison": True},
        )
        broker.publish(poison)
        for _ in range(3):
            worker.poll_once()

        dead = broker.list_dlq(status="DEAD")
        assert len(dead) == 1
        assert dead[0]["event_id"] == poison["event_id"]

        res = broker.replay_dlq(dead[0]["id"])
        assert res["replayed_count"] == 1
        assert len(broker.list_dlq(status="DEAD")) == 0
        db.close()
