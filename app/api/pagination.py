"""Opaque cursor pagination helpers for API collection responses."""
from __future__ import annotations

import base64
import json

from fastapi import HTTPException


def encode_cursor(value: str) -> str:
    return base64.urlsafe_b64encode(json.dumps({"after": str(value)}).encode()).decode().rstrip("=")


def decode_cursor(value: str | None) -> str | None:
    if not value:
        return None
    try:
        padded = value + "=" * (-len(value) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode())
        after = payload.get("after")
        if not isinstance(after, str) or not after:
            raise ValueError
        return after
    except (ValueError, TypeError, json.JSONDecodeError, UnicodeError) as exc:
        raise HTTPException(400, detail={"code": "invalid_cursor", "message": "Invalid pagination cursor"}) from exc


def page_response(items: list[dict], limit: int, identity_key: str = "record_id") -> dict:
    has_more = len(items) > limit
    visible = items[:limit]
    next_cursor = encode_cursor(visible[-1].get(identity_key, "")) if has_more and visible else None
    return {"items": visible, "next_cursor": next_cursor, "has_more": has_more}
