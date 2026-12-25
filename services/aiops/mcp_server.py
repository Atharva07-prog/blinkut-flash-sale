"""Model Context Protocol (MCP) stdio server for Blinkut AI Ops.

Lets Claude Desktop / Antigravity / any MCP client query live Blinkut logs,
RED metrics, DLQ status, and run root-cause analysis on incidents.

Usage:
    python -m services.aiops.mcp_server
"""
from __future__ import annotations

import json
import sys
from typing import Any

from services.aiops.main import analyze_incident
from shared.broker import get_broker
from shared.db import get_db

TOOLS = [
    {
        "name": "query_incident",
        "description": "Analyze Blinkut logs, RED metrics, lag, and DLQ to answer operational questions such as 'why did checkout errors spike at 20:03?'.",
        "inputSchema": {
            "type": "object",
            "properties": {"question": {"type": "string", "description": "Natural-language SRE question"}},
            "required": ["question"],
        },
    },
    {
        "name": "get_dlq_events",
        "description": "List dead-letter queue poison events awaiting investigation or replay.",
        "inputSchema": {"type": "object", "properties": {"status": {"type": "string"}}},
    },
    {
        "name": "replay_dlq",
        "description": "Replay DEAD events from the dead-letter queue back into the event stream.",
        "inputSchema": {"type": "object", "properties": {"dlq_id": {"type": "integer"}}},
    },
    {
        "name": "audit_inventory_invariants",
        "description": "Verify zero-oversell invariant across all dark store inventory rows.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def handle_rpc(msg: dict[str, Any]) -> dict[str, Any] | None:
    req_id = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": {"name": "blinkut-aiops-mcp", "version": "1.0.0"},
                "capabilities": {"tools": {}},
            },
        }
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        db = get_db()
        broker = get_broker(db)
        name = params.get("name")
        args = params.get("arguments") or {}
        if name == "query_incident":
            res = analyze_incident(db, str(args.get("question", "status?")))
        elif name == "get_dlq_events":
            res = {"dlq": broker.list_dlq(status=args.get("status"))}
        elif name == "replay_dlq":
            res = broker.replay_dlq(dlq_id=args.get("dlq_id"))
        elif name == "audit_inventory_invariants":
            rows = db.fetchall("SELECT store_id, product_id, available_stock, reserved_stock, confirmed_stock, total_stock FROM inventory")
            violations = [
                r
                for r in rows
                if int(r["available_stock"]) < 0
                or int(r["available_stock"]) + int(r["reserved_stock"]) + int(r["confirmed_stock"]) != int(r["total_stock"])
            ]
            res = {"checked_rows": len(rows), "oversell_count": len(violations), "violations": violations}
        else:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool {name}"}}
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"content": [{"type": "text", "text": json.dumps(res, indent=2, default=str)}]},
        }
    if req_id is None:
        return None
    return {"jsonrpc": "2.0", "id": req_id, "result": {}}


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        resp = handle_rpc(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
