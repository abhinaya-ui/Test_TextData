"""Redis-backed mutable workflow state for the Parquet storage mode."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from functools import lru_cache

import redis
from redis.exceptions import WatchError, RedisError

class RedisStorageUnavailable(RuntimeError):
    """Raised when workflow metadata cannot be durably read or written."""

from app.core.config import get_settings


@lru_cache(maxsize=4)
def _pool(url: str):
    return redis.Redis.from_url(url, decode_responses=True)


def _client():
    return _pool(get_settings().redis_url)


def client():
    return _client()


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def put(kind: str, identifier: str, value: dict) -> None:
    previous = get(kind, identifier) if kind in {"job", "document"} else None
    pipe = _client().pipeline()
    pipe.set(f"pdf-ingestion:{kind}:{identifier}", json.dumps(value, ensure_ascii=False))
    pipe.sadd(f"pdf-ingestion:index:{kind}", identifier)
    _status_index(pipe, kind, identifier, previous, value)
    _index(pipe, kind, identifier, value)
    try:
        pipe.execute()
    except RedisError as exc:
        raise RedisStorageUnavailable("Redis is unavailable for metadata persistence") from exc


def _status_index(pipe, kind: str, identifier: str, previous: dict | None,
                  value: dict) -> None:
    """Maintain bounded status/queue indexes alongside the canonical record."""
    if kind != "job":
        return
    prefix = "pdf-ingestion:jobs:status:"
    old_status = (previous or {}).get("status")
    new_status = value.get("status")
    if old_status and old_status != new_status:
        pipe.srem(f"{prefix}{old_status}", identifier)
    if new_status:
        pipe.sadd(f"{prefix}{new_status}", identifier)
    queue_key = "pdf-ingestion:jobs:queued"
    if new_status == "queued":
        pipe.sadd(queue_key, identifier)
    else:
        pipe.srem(queue_key, identifier)


def _index(pipe, kind: str, identifier: str, value: dict) -> None:
    """Secondary indexes, so lookups never have to scan every record."""
    if kind == "document":
        if value.get("sha256"):
            pipe.sadd(f"pdf-ingestion:sha:{value['sha256']}", identifier)
        if value.get("batch_id"):
            pipe.sadd(f"pdf-ingestion:batch-docs:{value['batch_id']}", identifier)
        if value.get("created_at"):
            pipe.zadd("pdf-ingestion:documents:created", {identifier: _timestamp(value["created_at"])})
    elif kind == "job" and value.get("document_id"):
        pipe.hset("pdf-ingestion:doc-job", value["document_id"], identifier)
        if value.get("created_at"):
            pipe.zadd("pdf-ingestion:jobs:created", {identifier: _timestamp(value["created_at"])})


def ensure_indexes() -> None:
    """Index records written before the indexes existed (runs once)."""
    connection = _client()
    if connection.exists("pdf-ingestion:indexes:v3"):
        return
    for kind in ("document", "job"):
        for identifier in identifiers(kind):
            value = get(kind, identifier)
            if value:
                pipe = connection.pipeline()
                _index(pipe, kind, identifier, value)
                _status_index(pipe, kind, identifier, None, value)
                pipe.execute()
    connection.set("pdf-ingestion:indexes:v3", "1")


def documents_with_hash(digest: str) -> list[dict]:
    ensure_indexes()
    return _many("document", _client().smembers(f"pdf-ingestion:sha:{digest}"))


def documents_in_batch(batch_id: str) -> list[dict]:
    ensure_indexes()
    return _many("document", _client().smembers(f"pdf-ingestion:batch-docs:{batch_id}"))


def job_for_document(document_id: str) -> dict | None:
    ensure_indexes()
    job_id = _client().hget("pdf-ingestion:doc-job", document_id)
    return get("job", job_id) if job_id else None


def _many(kind: str, ids) -> list[dict]:
    keys = [f"pdf-ingestion:{kind}:{identifier}" for identifier in ids]
    if not keys:
        return []
    return [json.loads(value) for value in _client().mget(keys) if value]


def get(kind: str, identifier: str) -> dict | None:
    try:
        value = _client().get(f"pdf-ingestion:{kind}:{identifier}")
    except RedisError as exc:
        raise RedisStorageUnavailable("Redis is unavailable for metadata lookup") from exc
    return json.loads(value) if value else None


def update(kind: str, identifier: str, **changes) -> dict | None:
    key = f"pdf-ingestion:{kind}:{identifier}"
    connection = _client()
    for _ in range(5):
        try:
            with connection.pipeline() as pipe:
                pipe.watch(key)
                raw = pipe.get(key)
                current = json.loads(raw) if raw else {}
                current.update(changes)
                pipe.multi()
                pipe.set(key, json.dumps(current, ensure_ascii=False))
                pipe.sadd(f"pdf-ingestion:index:{kind}", identifier)
                _status_index(pipe, kind, identifier, json.loads(raw) if raw else None, current)
                _index(pipe, kind, identifier, current)
                pipe.execute()
                return current
        except WatchError:
            continue
    raise RuntimeError(f"Concurrent update conflict for {kind}/{identifier}")

def transition(kind: str, identifier: str, *, expected_statuses: set[str], **changes) -> dict | None:
    """CAS transition used for job claims and other state-machine edges."""
    key = f"pdf-ingestion:{kind}:{identifier}"
    connection = _client()
    for _ in range(5):
        try:
            with connection.pipeline() as pipe:
                pipe.watch(key)
                raw = pipe.get(key)
                current = json.loads(raw) if raw else {}
                if current.get("status") not in expected_statuses:
                    return None
                current.update(changes)
                pipe.multi(); pipe.set(key, json.dumps(current, ensure_ascii=False))
                pipe.sadd(f"pdf-ingestion:index:{kind}", identifier)
                _status_index(pipe, kind, identifier, json.loads(raw) if raw else None, current)
                _index(pipe, kind, identifier, current)
                pipe.execute(); return current
        except WatchError:
            continue
    raise RuntimeError(f"Concurrent transition conflict for {kind}/{identifier}")


def append_error(batch_id: str | None, error: dict) -> None:
    key = f"pdf-ingestion:errors:{batch_id or 'global'}"
    _client().rpush(key, json.dumps(error, ensure_ascii=False, default=str))


def list_errors(batch_id: str) -> list[dict]:
    return [json.loads(value) for value in _client().lrange(f"pdf-ingestion:errors:{batch_id}", 0, -1)]


def identifiers(kind: str) -> list[str]:
    return list(_client().smembers(f"pdf-ingestion:index:{kind}"))


def count_jobs(statuses: set[str] | tuple[str, ...]) -> int:
    """Return the number of jobs in the indexed statuses without reading rows."""
    connection = _client()
    return sum(int(connection.scard(f"pdf-ingestion:jobs:status:{status}"))
               for status in statuses)

def ordered_identifiers(kind: str, *, start: int = 0, stop: int = 99) -> list[str]:
    key = f"pdf-ingestion:{kind}:created"
    return list(_client().zrange(key, start, stop))

def _timestamp(value: str) -> float:
    try:
        return datetime.fromisoformat(value).timestamp()
    except (TypeError, ValueError, OverflowError):
        return 0.0
