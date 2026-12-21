from fastapi import APIRouter
import redis

from app.core.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/health")
def health():
    return {"status": "alive"}


@router.get("/health/ready")
def readiness():
    try:
        redis.Redis.from_url(get_settings().redis_url).ping()
        return {"status": "ready", "storage": "parquet", "state": "redis"}
    except Exception:
        return {"status": "not_ready", "storage": "parquet", "state": "redis_unavailable"}
