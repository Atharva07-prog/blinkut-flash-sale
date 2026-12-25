"""Rebuilds the entire CQRS Catalog Read Model by replaying the durable event stream (M4).

Usage:
    python tools/replay_events.py
"""
from __future__ import annotations

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from services.catalog.consumer import CatalogProjector, VersionedCache
from shared.broker import get_broker
from shared.db import get_db


def main():
    db = get_db()
    broker = get_broker(db)
    projector = CatalogProjector(db, broker, VersionedCache())
    result = projector.rebuild_from_events()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
