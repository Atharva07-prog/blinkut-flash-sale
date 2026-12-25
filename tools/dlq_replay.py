"""Dead-Letter Queue (DLQ) Inspection & Replay Tool (G2).

Usage:
    python tools/dlq_replay.py list
    python tools/dlq_replay.py replay          # Replays all DEAD events
    python tools/dlq_replay.py replay --id 12  # Replays a single DLQ row
"""
from __future__ import annotations

import argparse
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from shared.broker import get_broker
from shared.db import get_db


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    p_rep = sub.add_parser("replay")
    p_rep.add_argument("--id", type=int, default=None)
    args = parser.parse_args()

    db = get_db()
    broker = get_broker(db)
    if args.cmd == "list":
        print(json.dumps(broker.list_dlq(), indent=2, default=str))
    elif args.cmd == "replay":
        print(json.dumps(broker.replay_dlq(dlq_id=args.id), indent=2, default=str))


if __name__ == "__main__":
    main()
