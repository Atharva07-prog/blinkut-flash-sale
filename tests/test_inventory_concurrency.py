from __future__ import annotations

import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from services.inventory.repository import InventoryRepository, SoldOutError
from shared.broker import EventBroker
from shared.config import Settings
from shared.db import Database


def make_env(tmp_dir: str):
    settings = Settings(db_backend="sqlite", sqlite_path=os.path.join(tmp_dir, "inv.db"), broker_backend="sqlite")
    db = Database(settings)
    db.init_schema()
    broker = EventBroker(db, settings)
    repo = InventoryRepository(db, broker)
    return db, broker, repo


def test_zero_oversell_under_heavy_concurrency():
    """Hammers ONE product at ONE store with 200 concurrent threads competing for 25 units."""
    with tempfile.TemporaryDirectory() as tmp:
        db, _broker, repo = make_env(tmp)
        repo.seed_stock("store-hot", "prod-hot", 25)

        barrier = threading.Barrier(20)
        successes = []
        sold_outs = []
        errors = []

        def worker(i: int):
            try:
                if i < 20:
                    barrier.wait(timeout=5)
                res = repo.reserve("store-hot", "prod-hot", 1, f"user-{i}")
                successes.append(res["reservation_id"])
            except SoldOutError:
                sold_outs.append(i)
            except Exception as exc:
                errors.append(str(exc))

        with ThreadPoolExecutor(max_workers=24) as pool:
            list(pool.map(worker, range(200)))

        assert errors == []
        assert len(successes) == 25
        assert len(sold_outs) == 175

        stock = repo.get_stock("store-hot", "prod-hot")
        assert stock["available_stock"] == 0
        assert stock["reserved_stock"] == 25
        assert stock["confirmed_stock"] == 0
        assert repo.audit_invariants()["oversell_count"] == 0
        db.close()


def test_confirm_release_idempotency_and_ttl_expiry():
    with tempfile.TemporaryDirectory() as tmp:
        db, _broker, repo = make_env(tmp)
        repo.seed_stock("store-1", "prod-1", 5)

        r1 = repo.reserve("store-1", "prod-1", 2, "u1", ttl_seconds=60)
        # Double confirm is idempotent
        c1 = repo.confirm(r1["reservation_id"], "ord-1")
        c2 = repo.confirm(r1["reservation_id"], "ord-1")
        assert c1["status"] == "CONFIRMED"
        assert c2["idempotent_replay"] is True

        # Releasing an already-confirmed reservation does NOT return stock
        rel = repo.release(r1["reservation_id"], "late_cancel")
        assert rel["status"] == "CONFIRMED"

        # TTL expiration releases unconfirmed reservation cleanly
        r2 = repo.reserve("store-1", "prod-1", 3, "u2", ttl_seconds=1)
        assert repo.get_stock("store-1", "prod-1")["available_stock"] == 0
        time.sleep(1.1)
        swept = repo.sweep_expired_reservations()
        assert swept == 1

        stock = repo.get_stock("store-1", "prod-1")
        assert stock["available_stock"] == 3
        assert stock["reserved_stock"] == 0
        assert stock["confirmed_stock"] == 2
        assert repo.audit_invariants()["invariant_ok"] is True
        db.close()
