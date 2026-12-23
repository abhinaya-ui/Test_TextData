"""Real Redis integration checks; skipped unless RELIABILITY_REDIS_URL is set."""
from __future__ import annotations

import os
import uuid

import pytest
import redis


pytestmark = pytest.mark.integration


def _redis():
    url = os.environ.get("RELIABILITY_REDIS_URL")
    if not url:
        pytest.skip("RELIABILITY_REDIS_URL is not configured")
    connection = redis.Redis.from_url(url, decode_responses=True, socket_timeout=2)
    connection.ping()
    return connection


def test_real_redis_claim_commit_and_restart_safe_state():
    connection = _redis()
    key = f"reliability:{uuid.uuid4().hex}"
    assert connection.set(key, "pending", nx=True, ex=30)
    assert not connection.set(key, "other", nx=True, ex=30)
    assert connection.get(key) == "pending"
    # Simulate broker/state restart by dropping the client connection; the
    # durable Redis value remains authoritative for this isolated test.
    connection.connection_pool.disconnect()
    assert connection.get(key) == "pending"
    connection.delete(key)
