"""API authentication, request correlation, and bounded rate limiting."""
from __future__ import annotations

import hashlib
import hmac
import threading
import time
from typing import Any

class RateLimiter:
    def __init__(self):
        self._lock = threading.Lock()
        self._windows: dict[str, tuple[int, float]] = {}

    def allow(self, key: str, limit: int, window: int) -> bool:
        # Version the namespace so counters from the old all-API limiter do
        # not continue throttling status polling after deployment.
        redis_key = "pdf-ingestion:rate:v2:ingestion:" + hashlib.sha256(key.encode()).hexdigest()
        try:
            from app.core.state import client
            connection = client()
            pipe = connection.pipeline()
            pipe.incr(redis_key)
            pipe.expire(redis_key, window)
            count, _ = pipe.execute()
            return int(count) <= limit
        except Exception:
            # Keep a bounded local fallback during a Redis outage; API work
            # will still fail at the storage boundary if state is required.
            pass
        now = time.monotonic()
        with self._lock:
            count, started = self._windows.get(key, (0, now))
            if now - started >= window:
                count, started = 0, now
            if count >= limit:
                self._windows[key] = (count, started)
                return False
            self._windows[key] = (count + 1, started)
            return True

rate_limiter = RateLimiter()

def client_key(request: Any) -> str:
    raw = request.headers.get("x-api-key", "anonymous") + ":" + (request.client.host if request.client else "unknown")
    return hashlib.sha256(raw.encode()).hexdigest()

def authenticate(request: Any, api_keys: set[str]) -> None:
    from fastapi import HTTPException
    presented = request.headers.get("x-api-key")
    if not presented:
        authorization = request.headers.get("authorization", "")
        if authorization.lower().startswith("bearer "):
            presented = authorization[7:].strip()
    if not presented or not any(hmac.compare_digest(presented, key) for key in api_keys):
        raise HTTPException(status_code=401, detail={"code": "authentication_required", "message": "Authentication required"})


def authorize_admin(request: Any, admin_keys: set[str]) -> None:
    if not admin_keys:
        raise HTTPException(status_code=503, detail={"code": "admin_auth_not_configured", "message": "Administrative authorization is not configured"})
    authenticate(request, admin_keys)

def request_id(request: Any) -> str:
    return request.headers.get("x-request-id") or hashlib.sha256(
        f"{time.time_ns()}:{id(request)}".encode()).hexdigest()[:20]
