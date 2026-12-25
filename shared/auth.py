from __future__ import annotations

import hmac
import time
from typing import Any, Optional

import jwt
from fastapi import Header, HTTPException, status

from shared.config import get_settings

JWT_ALGORITHM = "HS256"


def issue_user_token(user_id: str, expires_in_seconds: int = 86400 * 7, extra: Optional[dict[str, Any]] = None) -> str:
    settings = get_settings()
    now = int(time.time())
    payload: dict[str, Any] = {
        "sub": user_id,
        "role": "customer",
        "iat": now,
        "exp": now + expires_in_seconds,
    }
    if extra:
        payload.update(extra)
    return jwt.encode(payload, settings.jwt_secret, algorithm=JWT_ALGORITHM)


def verify_user_token(authorization: Optional[str]) -> dict[str, Any]:
    if not authorization:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Authorization header",
        )
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authorization header must use Bearer scheme",
        )
    token = parts[1].strip()
    settings = get_settings()
    try:
        return jwt.decode(token, settings.jwt_secret, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token expired") from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token") from exc


async def require_user(authorization: Optional[str] = Header(default=None)) -> dict[str, Any]:
    return verify_user_token(authorization)


def _extract_bearer(authorization: Optional[str]) -> Optional[str]:
    if not authorization:
        return None
    parts = authorization.split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None


def is_admin_token(x_admin_token: Optional[str], authorization: Optional[str] = None) -> bool:
    settings = get_settings()
    configured = settings.admin_api_token.strip()
    if not configured:
        return False
    candidate = (x_admin_token or "").strip() or (_extract_bearer(authorization) or "")
    if not candidate:
        return False
    return hmac.compare_digest(candidate, configured)


async def require_admin(
    x_admin_token: Optional[str] = Header(default=None, alias="X-Admin-Token"),
    authorization: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    """Protects demo, ops, token-minting, AI Ops, and internal endpoints."""
    settings = get_settings()
    if not settings.admin_api_token.strip():
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin endpoint locked: ADMIN_API_TOKEN is not configured on this deployment",
        )
    if not is_admin_token(x_admin_token, authorization):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-Admin-Token",
        )
    return {"sub": "admin", "role": "admin", "is_admin": True}


async def require_user_or_admin(
    x_admin_token: Optional[str] = Header(default=None, alias="X-Admin-Token"),
    authorization: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    """Allows either an authenticated order owner (Bearer JWT) or an admin (X-Admin-Token)."""
    if is_admin_token(x_admin_token, authorization):
        return {"sub": "admin", "role": "admin", "is_admin": True}
    claims = verify_user_token(authorization)
    claims["is_admin"] = False
    return claims


def verify_internal_service_token(token: Optional[str]) -> None:
    settings = get_settings()
    if not token or not hmac.compare_digest(token, settings.internal_service_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid or missing internal service token",
        )


def internal_headers(correlation_id: Optional[str] = None) -> dict[str, str]:
    settings = get_settings()
    headers = {"X-Service-Token": settings.internal_service_token}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id
    return headers


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Computes `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`."""
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_payload, "sha256").hexdigest()
    return f"t={timestamp},v1={digest}"


def verify_webhook_signature(
    secret: str,
    header_value: Optional[str],
    raw_body: bytes,
    tolerance_seconds: int = 300,
) -> tuple[bool, str]:
    if not header_value:
        return False, "Missing X-Signature header"
    parts: dict[str, str] = {}
    for item in header_value.split(","):
        if "=" in item:
            k, v = item.strip().split("=", 1)
            parts[k.strip()] = v.strip()
    ts_str = parts.get("t")
    sig_v1 = parts.get("v1")
    if not ts_str or not sig_v1:
        return False, "Malformed X-Signature header; expected t=<unix>,v1=<hex>"
    try:
        ts = int(ts_str)
    except ValueError:
        return False, "Invalid timestamp in X-Signature"
    if tolerance_seconds > 0 and abs(int(time.time()) - ts) > tolerance_seconds:
        return False, "Webhook timestamp outside replay tolerance window"
    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    expected = hmac.new(secret.encode("utf-8"), signed_payload, "sha256").hexdigest()
    if not hmac.compare_digest(expected, sig_v1.lower()):
        return False, "Signature mismatch"
    return True, "ok"
