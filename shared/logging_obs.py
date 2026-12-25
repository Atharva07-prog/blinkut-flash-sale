from __future__ import annotations

import collections
import contextvars
import json
import logging
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Optional

from fastapi import Request, Response
from prometheus_client import Counter, Gauge, Histogram, generate_latest
from starlette.middleware.base import BaseHTTPMiddleware

correlation_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("correlation_id", default="-")

# Global Prometheus RED metrics
HTTP_REQUESTS_TOTAL = Counter(
    "blinkut_http_requests_total",
    "Total HTTP requests",
    ["service", "method", "path", "status"],
)
HTTP_REQUEST_DURATION = Histogram(
    "blinkut_http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["service", "method", "path"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
INVENTORY_RESERVATIONS_TOTAL = Counter(
    "blinkut_inventory_reservations_total",
    "Inventory reservation attempts by outcome",
    ["outcome"],  # reserved | sold_out | shed | error
)
INVENTORY_OVERSELL_COUNT = Gauge(
    "blinkut_inventory_oversell_count",
    "Observed oversell count (must always be 0)",
)
CACHE_LOOKUPS_TOTAL = Counter(
    "blinkut_cache_lookups_total",
    "Catalog cache lookup outcomes",
    ["tier", "outcome"],  # l1/l2, hit/miss/stale
)
CONSUMER_LAG_GAUGE = Gauge(
    "blinkut_consumer_lag_events",
    "Pending unprocessed events per consumer group",
    ["consumer_group"],
)
DLQ_DEPTH_GAUGE = Gauge(
    "blinkut_dlq_depth",
    "Dead-letter queue depth",
)
SAGA_TRANSITIONS_TOTAL = Counter(
    "blinkut_saga_transitions_total",
    "Checkout saga state transitions",
    ["state"],  # initiated | confirmed | failed | compensated | webhook_duplicate
)


class TelemetryStore:
    """Thread-safe in-process ring buffer for structured logs and latency snapshots.

    Also persisted to DB logs table by services so AI Ops works across multi-process deployments.
    """

    def __init__(self, max_logs: int = 2000, max_latencies: int = 2000) -> None:
        self._lock = threading.Lock()
        self.logs: Deque[dict[str, Any]] = collections.deque(maxlen=max_logs)
        self.latencies_ms: Deque[float] = collections.deque(maxlen=max_latencies)
        self.total_requests = 0
        self.total_errors = 0
        self.total_429 = 0
        self.total_409 = 0
        self.by_service: dict[str, dict[str, float]] = {}

    def record_log(self, entry: dict[str, Any]) -> None:
        with self._lock:
            self.logs.append(entry)

    def record_http(self, service: str, status_code: int, duration_ms: float) -> None:
        with self._lock:
            self.total_requests += 1
            if status_code >= 500:
                self.total_errors += 1
            elif status_code == 429:
                self.total_429 += 1
            elif status_code == 409:
                self.total_409 += 1
            self.latencies_ms.append(duration_ms)
            svc = self.by_service.setdefault(
                service, {"requests": 0, "errors": 0, "rate_limited": 0, "conflicts": 0, "sum_ms": 0.0}
            )
            svc["requests"] += 1
            if status_code >= 500:
                svc["errors"] += 1
            if status_code == 429:
                svc["rate_limited"] += 1
            if status_code == 409:
                svc["conflicts"] += 1
            svc["sum_ms"] += duration_ms

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            lats = sorted(self.latencies_ms)
            n = len(lats)
            p50 = lats[int(n * 0.50)] if n else 0.0
            p95 = lats[min(n - 1, int(n * 0.95))] if n else 0.0
            p99 = lats[min(n - 1, int(n * 0.99))] if n else 0.0
            err_rate = (self.total_errors / self.total_requests * 100.0) if self.total_requests else 0.0
            return {
                "total_requests": self.total_requests,
                "total_errors": self.total_errors,
                "total_429": self.total_429,
                "total_409": self.total_409,
                "error_rate_pct": round(err_rate, 3),
                "p50_ms": round(p50, 2),
                "p95_ms": round(p95, 2),
                "p99_ms": round(p99, 2),
                "services": dict(self.by_service),
                "recent_logs": list(self.logs)[-100:],
            }


telemetry = TelemetryStore()
_db_log_sink: Optional[Callable[[dict[str, Any]], None]] = None


def set_db_log_sink(sink: Callable[[dict[str, Any]], None]) -> None:
    global _db_log_sink
    _db_log_sink = sink


class JsonFormatter(logging.Formatter):
    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service_name,
            "correlation_id": correlation_id_var.get("-"),
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            payload.update(extra)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        telemetry.record_log(payload)
        if _db_log_sink is not None and (
            record.levelno >= logging.WARNING or payload.get("message") != "http_request"
        ):
            try:
                _db_log_sink(payload)
            except Exception:
                pass
        return json.dumps(payload, default=str)


def get_logger(service_name: str, name: Optional[str] = None) -> logging.Logger:
    logger = logging.getLogger(name or f"blinkut.{service_name}")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter(service_name))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def log_event(logger: logging.Logger, level: int, message: str, **fields: Any) -> None:
    logger.log(level, message, extra={"extra_fields": fields})


def normalize_path(path: str) -> str:
    """Reduce cardinality for Prometheus path labels."""
    parts = [p for p in path.split("/") if p]
    out: list[str] = []
    for i, part in enumerate(parts):
        if i > 0 and parts[i - 1] in {"stores", "orders", "products", "nearest-stock"}:
            out.append(":id")
        else:
            out.append(part)
    return "/" + "/".join(out)


class ObservabilityMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: Any, service_name: str) -> None:
        super().__init__(app)
        self.service_name = service_name
        self.logger = get_logger(service_name)

    async def dispatch(self, request: Request, call_next: Callable[..., Any]) -> Response:
        cid = request.headers.get("X-Correlation-ID") or f"cid-{uuid.uuid4().hex[:16]}"
        token = correlation_id_var.set(cid)
        start = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Correlation-ID"] = cid
            response.headers["X-Service"] = self.service_name
            return response
        except Exception as exc:
            log_event(
                self.logger,
                logging.ERROR,
                "unhandled_exception",
                path=request.url.path,
                method=request.method,
                error=str(exc),
            )
            raise
        finally:
            duration_s = time.perf_counter() - start
            duration_ms = duration_s * 1000.0
            norm_path = normalize_path(request.url.path)
            if request.url.path not in {"/metrics", "/health"}:
                HTTP_REQUESTS_TOTAL.labels(
                    service=self.service_name,
                    method=request.method,
                    path=norm_path,
                    status=str(status_code),
                ).inc()
                HTTP_REQUEST_DURATION.labels(
                    service=self.service_name,
                    method=request.method,
                    path=norm_path,
                ).observe(duration_s)
                telemetry.record_http(self.service_name, status_code, duration_ms)
                log_event(
                    self.logger,
                    logging.INFO if status_code < 500 else logging.ERROR,
                    "http_request",
                    method=request.method,
                    path=request.url.path,
                    status=status_code,
                    duration_ms=round(duration_ms, 2),
                )
            correlation_id_var.reset(token)


def metrics_response() -> Response:
    return Response(content=generate_latest(), media_type="text/plain; version=0.0.4; charset=utf-8")
