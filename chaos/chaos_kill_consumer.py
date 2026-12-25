"""Chaos Test (G1): Simulates killing the Catalog consumer mid-flow, pumping inventory
mutations through the Outbox -> Broker, then restarting a fresh consumer and verifying
zero lost events and exact read-model convergence.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from services.catalog.consumer import CatalogProjector, VersionedCache
from services.inventory.repository import InventoryRepository
from shared.broker import EventBroker
from shared.config import Settings
from shared.db import Database


def run_chaos_test() -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(db_backend="sqlite", sqlite_path=os.path.join(tmp, "chaos.db"), broker_backend="sqlite")
        db = Database(settings)
        db.init_schema()
        broker = EventBroker(db, settings)
        repo = InventoryRepository(db, broker)
        cache = VersionedCache(ttl_seconds=30)

        # Phase 1: Healthy consumer processes initial seed + 5 reservations
        consumer_1 = CatalogProjector(db, broker, cache)
        repo.seed_stock("store-chaos", "prod-chaos", 50)
        for i in range(5):
            repo.reserve("store-chaos", "prod-chaos", 1, f"u-{i}")
        repo.publish_pending_outbox()
        consumer_1.poll_once("catalog-instance-1")
        mid_row = db.fetchone("SELECT available_stock FROM catalog_read_model WHERE store_id='store-chaos' AND product_id='prod-chaos'")
        assert mid_row["available_stock"] == 45

        # Phase 2: KILL consumer_1 mid-flow!
        del consumer_1
        for i in range(5, 25):
            r = repo.reserve("store-chaos", "prod-chaos", 1, f"u-{i}")
            if i % 2 == 0:
                repo.confirm(r["reservation_id"], f"ord-{i}")
            else:
                repo.release(r["reservation_id"], "chaos_cancel")
        repo.publish_pending_outbox()

        lag_while_dead = broker.consumer_lag(CatalogProjector.CONSUMER_GROUP)
        assert lag_while_dead > 0, "Expected backlog while consumer is dead"

        # Phase 3: Restart fresh consumer instance_2 -> drains backlog cleanly
        consumer_2 = CatalogProjector(db, broker, cache)
        drained = consumer_2.poll_once("catalog-instance-2", batch_size=200)
        lag_after = broker.consumer_lag(CatalogProjector.CONSUMER_GROUP)

        truth = repo.get_stock("store-chaos", "prod-chaos")
        read_model = db.fetchone("SELECT available_stock, reserved_stock, confirmed_stock, version FROM catalog_read_model WHERE store_id='store-chaos' AND product_id='prod-chaos'")

        assert lag_after == 0
        assert truth["available_stock"] == read_model["available_stock"]
        assert truth["reserved_stock"] == read_model["reserved_stock"]
        assert truth["confirmed_stock"] == read_model["confirmed_stock"]
        assert truth["version"] == read_model["version"]

        result = {
            "status": "PASSED",
            "lag_while_consumer_dead": lag_while_dead,
            "events_drained_on_recovery": drained,
            "lag_after_recovery": lag_after,
            "source_of_truth": {
                "available": truth["available_stock"],
                "reserved": truth["reserved_stock"],
                "confirmed": truth["confirmed_stock"],
                "version": truth["version"],
            },
            "read_model": {
                "available": read_model["available_stock"],
                "reserved": read_model["reserved_stock"],
                "confirmed": read_model["confirmed_stock"],
                "version": read_model["version"],
            },
            "exact_convergence": True,
        }
        db.close()
        return result


if __name__ == "__main__":
    print(json.dumps(run_chaos_test(), indent=2))
