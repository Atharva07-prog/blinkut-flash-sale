from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import uuid
from typing import Any, Callable, Optional

from shared.auth import compute_webhook_signature
from shared.config import get_settings
from shared.logging_obs import get_logger, log_event

logger = get_logger("mock-payment")


class MockPaymentProvider:
    """Simulates a real payment gateway with delayed, HMAC-signed, sometimes failing webhooks."""

    def __init__(self) -> None:
        self.settings = get_settings()

    def create_payment_intent(
        self,
        order_id: str,
        amount_cents: int,
        user_id: str,
        simulate_failure: Optional[bool] = None,
    ) -> dict[str, Any]:
        payment_id = f"pay_{uuid.uuid4().hex[:18]}"
        should_fail = (
            simulate_failure
            if simulate_failure is not None
            else (random.random() < self.settings.mock_payment_failure_rate)
        )
        return {
            "payment_id": payment_id,
            "order_id": order_id,
            "amount_cents": amount_cents,
            "currency": "INR",
            "user_id": user_id,
            "status": "REQUIRES_CAPTURE",
            "will_fail": should_fail,
        }

    def build_signed_webhook(
        self,
        order_id: str,
        payment_id: str,
        succeeded: bool = True,
        event_id: Optional[str] = None,
        secret: Optional[str] = None,
    ) -> tuple[bytes, str]:
        evt_id = event_id or f"wh_{uuid.uuid4().hex[:16]}"
        body = {
            "event_id": evt_id,
            "type": "payment.succeeded" if succeeded else "payment.failed",
            "order_id": order_id,
            "payment_id": payment_id,
            "status": "succeeded" if succeeded else "failed",
            "timestamp": int(time.time()),
        }
        raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
        sig = compute_webhook_signature(secret or self.settings.payment_webhook_secret, int(time.time()), raw)
        return raw, sig

    async def schedule_webhook_delivery(
        self,
        handler: Callable[[bytes, str], Any],
        order_id: str,
        payment_id: str,
        succeeded: bool,
        delay_ms: Optional[int] = None,
    ) -> None:
        delay_s = max(0.01, (delay_ms if delay_ms is not None else self.settings.mock_payment_delay_ms) / 1000.0)
        await asyncio.sleep(delay_s)
        raw, sig = self.build_signed_webhook(order_id, payment_id, succeeded=succeeded)
        try:
            await handler(raw, sig)
            log_event(
                logger,
                logging.INFO,
                "mock_webhook_delivered",
                order_id=order_id,
                payment_id=payment_id,
                succeeded=succeeded,
                delay_ms=int(delay_s * 1000),
            )
        except Exception as exc:
            log_event(logger, logging.ERROR, "mock_webhook_failed", order_id=order_id, error=str(exc))
