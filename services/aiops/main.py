from __future__ import annotations

import json
import re
import time
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from fastapi import Depends, FastAPI
from pydantic import BaseModel

from shared.auth import require_admin

from shared.broker import get_broker
from shared.config import get_settings
from shared.db import Database, get_db
from shared.logging_obs import ObservabilityMiddleware, metrics_response, telemetry


class AskRequest(BaseModel):
    question: str


def _parse_hhmm(question: str) -> Optional[str]:
    m = re.search(r"\b(\d{1,2}:\d{2})\b", question)
    return m.group(1) if m else None


def analyze_incident(db: Database, question: str) -> dict[str, Any]:
    """Grounds root-cause analysis in real structured logs, RED metrics, outbox, and DLQ state."""
    q = question.lower()
    hhmm = _parse_hhmm(question)
    rows = db.fetchall(
        "SELECT ts, level, service, correlation_id, message, payload_json FROM structured_logs ORDER BY id DESC LIMIT 400"
    )
    entries = []
    for r in rows:
        try:
            payload = json.loads(r["payload_json"])
        except Exception:
            payload = dict(r)
        entries.append(payload)

    # Fallback to in-memory ring buffer if DB table empty
    if not entries:
        entries = list(telemetry.logs)

    matched_time_entries = (
        [e for e in entries if hhmm in str(e.get("ts", "")) or hhmm in str(e.get("window", "")) or hhmm in str(e.get("message", ""))]
        if hhmm
        else entries
    )
    target = matched_time_entries if matched_time_entries else entries

    error_entries = [e for e in target if str(e.get("level", "")).upper() in {"ERROR", "WARNING"}]
    by_service = Counter(e.get("service", "unknown") for e in error_entries)
    by_reason = Counter(
        str(e.get("reason") or e.get("error") or e.get("message") or "unknown") for e in error_entries
    )
    sample_cids = [str(e.get("correlation_id")) for e in error_entries if e.get("correlation_id") and e.get("correlation_id") != "-"][:5]

    snap = telemetry.snapshot()
    broker = get_broker(db)
    lag_info = broker.update_metrics()
    outbox_pending = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
    inv_rows = db.fetchall("SELECT available_stock, reserved_stock, confirmed_stock, total_stock FROM inventory")
    oversell = sum(
        1
        for r in inv_rows
        if int(r["available_stock"]) < 0
        or int(r["reserved_stock"]) < 0
        or int(r["confirmed_stock"]) < 0
        or (int(r["available_stock"]) + int(r["reserved_stock"]) + int(r["confirmed_stock"]) != int(r["total_stock"]))
    )

    findings: list[str] = []
    root_cause = "No active anomaly detected in the queried window."
    remediation: list[str] = []

    if error_entries:
        top_svc, top_svc_cnt = by_service.most_common(1)[0]
        top_reason, top_reason_cnt = by_reason.most_common(1)[0]
        window_label = f"around {hhmm}" if hhmm else "in the recent telemetry window"
        findings.append(
            f"Found {len(error_entries)} warning/error log events {window_label}; `{top_svc}` accounted for {top_svc_cnt} of them."
        )
        findings.append(f"Top failure signature: `{top_reason}` ({top_reason_cnt} occurrences).")
        if "timeout" in top_reason.lower() or "payment" in top_reason.lower() or "502" in top_reason.lower() or "webhook" in top_reason.lower():
            root_cause = (
                f"Checkout error spike {window_label} was driven by downstream payment/inventory pressure "
                f"(`{top_reason}` in `{top_svc}`), triggering saga compensations and circuit-breaker protection."
            )
            remediation = [
                "Verify mock/live payment provider latency & webhook retry queue.",
                "Confirm inventory reservations were cleanly released (zero stuck locks).",
                "Check waiting-room threshold (`WAITING_ROOM_MAX_CONCURRENT`) and shed ratio.",
            ]
        elif "429" in top_reason or "shed" in top_reason.lower() or "rate" in top_reason.lower():
            root_cause = f"Load shedding activated {window_label} due to spike exceeding token-bucket / waiting-room capacity."
            remediation = [
                "Scale checkout & inventory replicas horizontally.",
                "Confirm HTTP 429 responses included `Retry-After` headers and catalog stayed healthy.",
            ]
        else:
            root_cause = f"Elevated `{top_svc}` errors {window_label}: `{top_reason}` ({top_reason_cnt}x)."
            remediation = [
                f"Inspect correlated traces: {', '.join(sample_cids) or 'n/a'}.",
                "Check consumer lag and dead-letter queue for stuck events.",
            ]
    else:
        findings.append("Zero ERROR/WARNING logs matched the queried window.")

    if lag_info["dlq_depth"] > 0:
        findings.append(f"Dead-letter queue currently holds {lag_info['dlq_depth']} poison event(s).")
        remediation.append("Inspect and replay resolved poison events via `/internal/dlq/replay` or `tools/dlq_replay.py`.")

    if int(outbox_pending["cnt"] if outbox_pending else 0) > 0:
        findings.append(f"Outbox relay has {outbox_pending['cnt']} PENDING event(s) awaiting publish.")

    if "oversell" in q or "stock" in q or True:
        findings.append(f"Inventory invariant check: oversell_count = {oversell} across {len(inv_rows)} SKU-store rows.")

    answer_lines = [
        f"**Root cause:** {root_cause}",
        "",
        "**Evidence from logs & metrics:**",
        *[f"- {f}" for f in findings],
        f"- Traffic snapshot: {snap['total_requests']} requests, p95={snap['p95_ms']}ms, error_rate={snap['error_rate_pct']}%, 429s={snap['total_429']}, 409s={snap['total_409']}",
        f"- Consumer lag: {lag_info['consumer_lag']} | DLQ depth: {lag_info['dlq_depth']}",
    ]
    if sample_cids:
        answer_lines.append(f"- Sample correlation IDs: {', '.join(sample_cids)}")
    if remediation:
        answer_lines.append("")
        answer_lines.append("**Recommended actions:**")
        answer_lines.extend([f"- {r}" for r in remediation])


    short = None
    if re.search(r"oversell|over-sell|oversold|stock|inventory", q):
        verdict = "No oversell." if oversell == 0 else f"Yes: {oversell} stock record(s) are inconsistent."
        short = f"{verdict} Checked {len(inv_rows)} store-product records; oversell_count = {oversell}."
    elif re.search(r"dlq|dead|poison|stuck|queue|lag", q):
        short = f"Dead-letter queue: {lag_info['dlq_depth']} event(s). Consumer lag: {lag_info['consumer_lag']}."
    elif re.search(r"latency|slow|fast|speed|p95|p99|performance", q):
        short = f"Latency: p50 {snap['p50_ms']} ms, p95 {snap['p95_ms']} ms, p99 {snap['p99_ms']} ms over {snap['total_requests']} requests."
    elif re.search(r"order|sale|sold", q):
        counts = db.fetchall("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status")
        short = "Orders: " + (", ".join(f"{r['status']} = {r['cnt']}" for r in counts) or "none yet") + "."
    elif not re.search(r"error|spike|fail|why|incident|wrong|issue|problem|health|timeout", q):
        short = "I can answer about: errors and spikes, oversell and stock, orders, latency, and the dead-letter queue."



    return {
        "question": question,
        "window": hhmm or "recent",
        "root_cause": root_cause,
         "answer": short or "\n".join(answer_lines),
        "evidence": {
            "error_event_count": len(error_entries),
            "errors_by_service": dict(by_service),
            "top_reasons": dict(by_reason.most_common(5)),
            "sample_correlation_ids": sample_cids,
            "oversell_count": oversell,
            "consumer_lag": lag_info["consumer_lag"],
            "dlq_depth": lag_info["dlq_depth"],
            "outbox_pending": int(outbox_pending["cnt"] if outbox_pending else 0),
            "metrics_snapshot": {
                "total_requests": snap["total_requests"],
                "p50_ms": snap["p50_ms"],
                "p95_ms": snap["p95_ms"],
                "p99_ms": snap["p99_ms"],
                "error_rate_pct": snap["error_rate_pct"],
                "total_429": snap["total_429"],
                "total_409": snap["total_409"],
            },
        },
        "mode": "deterministic_grounded",
    }


async def _optional_llm_enhance(base: dict[str, Any]) -> dict[str, Any]:
    """If OPENAI_API_KEY is configured, synthesizes a crisp executive summary grounded in evidence."""
    settings = get_settings()
    if not settings.openai_api_key:
        return base
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {settings.openai_api_key}"},
                json={
                    "model": "gpt-4o-mini",
                    "messages": [
                        {
                            "role": "system",
                            "content": "You are Blinkut's SRE AI Ops Copilot. Answer strictly using the provided logs and metrics JSON. Be concise and cite exact numbers and correlation IDs.",
                        },
                        {
                            "role": "user",
                            "content": f"Question: {base['question']}\n\nTelemetry Evidence:\n{json.dumps(base['evidence'], indent=2)}",
                        },
                    ],
                    "temperature": 0.1,
                },
            )
            if r.status_code == 200:
                base["answer"] = r.json()["choices"][0]["message"]["content"]
                base["mode"] = "openai_grounded"
    except Exception:
        pass
    return base


def seed_incident_2003(db: Database) -> dict[str, Any]:
    """Seeds realistic correlated structured logs for a 20:03 checkout spike (for live M7 demo)."""
    now = time.time()
    events = [
        ("2026-12-21T20:03:02Z", "WARNING", "gateway", "cid-spike-2003a", "waiting_room_load_shed", {"status": 429, "retry_after": 2, "window": "20:03", "reason": "waiting_room_full: 200/200 in-flight"}),
        ("2026-12-21T20:03:05Z", "ERROR", "checkout", "cid-spike-2003b", "payment_provider_timeout", {"status": 502, "order_id": "ord_2003_101", "duration_ms": 2012, "window": "20:03", "reason": "payment_gateway_timeout after 2000ms"}),
        ("2026-12-21T20:03:07Z", "ERROR", "checkout", "cid-spike-2003c", "payment_provider_timeout", {"status": 502, "order_id": "ord_2003_102", "duration_ms": 2008, "window": "20:03", "reason": "payment_gateway_timeout after 2000ms"}),
        ("2026-12-21T20:03:09Z", "ERROR", "checkout", "cid-spike-2003d", "payment_provider_timeout", {"status": 502, "order_id": "ord_2003_103", "duration_ms": 2021, "window": "20:03", "reason": "payment_gateway_timeout after 2000ms"}),
        ("2026-12-21T20:03:11Z", "WARNING", "checkout", "cid-spike-2003b", "order_failed_compensated", {"order_id": "ord_2003_101", "window": "20:03", "reason": "payment_timeout_compensation_released_stock"}),
        ("2026-12-21T20:03:15Z", "ERROR", "checkout", "cid-spike-2003e", "webhook_signature_delay", {"status": 502, "window": "20:03", "reason": "payment_gateway_timeout after 2000ms"}),
        ("2026-12-21T20:03:19Z", "WARNING", "inventory", "cid-spike-2003f", "lock_contention_elevated", {"store_id": "store-001", "product_id": "prod-sweets-box", "p95_ms": 148, "window": "20:03", "reason": "hot_row_contention on store-001:prod-sweets-box"}),
    ]
    for ts, level, service, cid, msg, extra in events:
        payload = {"ts": ts, "level": level, "service": service, "correlation_id": cid, "message": msg, **extra}
        db.execute(
            "INSERT INTO structured_logs (ts, level, service, correlation_id, message, payload_json, epoch) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ts, level, service, cid, msg, json.dumps(payload), now),
        )
        telemetry.record_log(payload)
    return {"seeded_events": len(events), "incident_window": "20:03", "sample_question": "Why did checkout errors spike at 20:03?"}


def create_aiops_app() -> FastAPI:
    db = get_db()
    app = FastAPI(title="Blinkut AI Ops Copilot", version="1.0.0")
    app.add_middleware(ObservabilityMiddleware, service_name="aiops")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "service": "aiops"}

    @app.get("/metrics")
    async def metrics():
        return metrics_response()

    @app.post("/api/aiops/ask")
    async def ask_copilot(
        payload: AskRequest,
        _admin: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        base = analyze_incident(db, payload.question)
        return await _optional_llm_enhance(base)

    @app.post("/api/aiops/simulate-incident")
    async def simulate_incident(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        return seed_incident_2003(db)

    @app.get("/api/aiops/overview")
    async def ops_overview(_admin: dict[str, Any] = Depends(require_admin)) -> dict[str, Any]:
        broker = get_broker(db)
        lag = broker.update_metrics()
        snap = telemetry.snapshot()
        outbox_pending = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING'")
        outbox_pub = db.fetchone("SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PUBLISHED'")
        orders_total = db.fetchone("SELECT COUNT(*) AS cnt FROM orders")
        orders_confirmed = db.fetchone("SELECT COUNT(*) AS cnt FROM orders WHERE status = 'CONFIRMED'")
        orders_failed = db.fetchone("SELECT COUNT(*) AS cnt FROM orders WHERE status = 'FAILED'")
        inv_rows = db.fetchall("SELECT available_stock, reserved_stock, confirmed_stock, total_stock FROM inventory")
        oversell = sum(
            1
            for r in inv_rows
            if int(r["available_stock"]) < 0
            or int(r["reserved_stock"]) < 0
            or int(r["confirmed_stock"]) < 0
            or (int(r["available_stock"]) + int(r["reserved_stock"]) + int(r["confirmed_stock"]) != int(r["total_stock"]))
        )
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "oversell_count": oversell,
            "red_metrics": snap,
            "consumer_lag": lag["consumer_lag"],
            "dlq_depth": lag["dlq_depth"],
            "outbox": {
                "pending": int(outbox_pending["cnt"]) if outbox_pending else 0,
                "published": int(outbox_pub["cnt"]) if outbox_pub else 0,
            },
            "orders": {
                "total": int(orders_total["cnt"]) if orders_total else 0,
                "confirmed": int(orders_confirmed["cnt"]) if orders_confirmed else 0,
                "failed": int(orders_failed["cnt"]) if orders_failed else 0,
            },
        }

    return app


app = create_aiops_app()
