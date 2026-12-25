from __future__ import annotations

import threading
import time
from typing import Any


class TokenBucketRateLimiter:
    """Thread-safe token bucket limiter supporting global and per-key limits."""

    def __init__(self, rate_per_sec: float, burst: int) -> None:
        self.rate = max(1.0, float(rate_per_sec))
        self.burst = max(1, int(burst))
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[float, float]] = {}

    def allow(self, key: str = "global", tokens: float = 1.0) -> tuple[bool, int]:
        """Returns (allowed, retry_after_seconds)."""
        now = time.monotonic()
        with self._lock:
            avail, last = self._buckets.get(key, (float(self.burst), now))
            elapsed = max(0.0, now - last)
            avail = min(float(self.burst), avail + elapsed * self.rate)
            if avail >= tokens:
                self._buckets[key] = (avail - tokens, now)
                return True, 0
            deficit = tokens - avail
            retry_after = max(1, int((deficit / self.rate) + 0.999))
            self._buckets[key] = (avail, now)
            return False, retry_after


class FlashWaitingRoom:
    """Virtual waiting room / concurrency gate for hot flash-drop products.

    Caps in-flight reserve attempts (`max_concurrent`) and tracks queue depth (`max_queue`).
    When overloaded, sheds traffic cleanly with HTTP 429 + `Retry-After` so DB never collapses.
    """

    def __init__(self, max_concurrent: int = 200, max_queue: int = 1000, enabled: bool = True) -> None:
        self.max_concurrent = max_concurrent
        self.max_queue = max_queue
        self.enabled = enabled
        self._lock = threading.Lock()
        self._inflight = 0
        self._admitted_total = 0
        self._shed_total = 0

    def try_enter(self) -> tuple[bool, int]:
        if not self.enabled:
            return True, 0
        with self._lock:
            if self._inflight >= self.max_concurrent:
                self._shed_total += 1
                retry_after = max(1, min(10, 1 + (self._inflight - self.max_concurrent) // 25))
                return False, retry_after
            self._inflight += 1
            self._admitted_total += 1
            return True, 0

    def exit(self) -> None:
        if not self.enabled:
            return
        with self._lock:
            self._inflight = max(0, self._inflight - 1)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self.enabled,
                "inflight": self._inflight,
                "max_concurrent": self.max_concurrent,
                "max_queue": self.max_queue,
                "admitted_total": self._admitted_total,
                "shed_total": self._shed_total,
            }


class CircuitBreaker:
    """Simple circuit breaker (CLOSED -> OPEN -> HALF_OPEN) for downstream service isolation."""

    def __init__(self, name: str, failure_threshold: int = 5, reset_timeout_s: float = 10.0) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._lock = threading.Lock()
        self.state = "CLOSED"
        self.failures = 0
        self.opened_at = 0.0

    def allow_request(self) -> bool:
        with self._lock:
            if self.state == "CLOSED":
                return True
            if self.state == "OPEN":
                if time.monotonic() - self.opened_at >= self.reset_timeout_s:
                    self.state = "HALF_OPEN"
                    return True
                return False
            return True

    def record_success(self) -> None:
        with self._lock:
            self.failures = 0
            self.state = "CLOSED"

    def record_failure(self) -> None:
        with self._lock:
            self.failures += 1
            if self.failures >= self.failure_threshold or self.state == "HALF_OPEN":
                self.state = "OPEN"
                self.opened_at = time.monotonic()

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {"name": self.name, "state": self.state, "failures": self.failures}
