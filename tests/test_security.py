import pytest
from types import SimpleNamespace
from app.core.security import RateLimiter, authenticate


def test_rate_limiter_enforces_window_limit():
    limiter = RateLimiter()
    assert limiter.allow("client", 2, 60)
    assert limiter.allow("client", 2, 60)
    assert not limiter.allow("client", 2, 60)


def test_authentication_rejects_missing_or_invalid_key():
    request = SimpleNamespace(headers={})
    with pytest.raises(Exception):
        authenticate(request, {"expected"})
